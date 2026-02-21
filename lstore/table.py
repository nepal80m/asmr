from lstore.index import Index
from lstore.page import Page
from time import time
try:
    from lstore.bufferpool import LRUBufferPool, ClockBufferPool, FIFOBufferPool
    BUFFERPOOL_AVAILABLE = True
except ImportError:
    BUFFERPOOL_AVAILABLE = False

INDIRECTION_COLUMN = 0
RID_COLUMN = 1
TIMESTAMP_COLUMN = 2
SCHEMA_ENCODING_COLUMN = 3


class Record:

    def __init__(self, rid, key, columns):
        self.rid = rid
        self.key = key
        self.columns = columns


class Table:

    """
    :param name: string         #Table name
    :param num_columns: int     #Number of Columns: all columns are integer
    :param key: int             #Index of table key in columns
    """
    def __init__(self, name, num_columns, key, bufferpool_strategy=None, bufferpool_size=100):
        self.name = name
        self.key = key
        self.num_columns = num_columns
        
        # Total columns = user columns + 4 metadata columns
        self.num_metadata_cols = 4
        self.total_columns = num_columns + self.num_metadata_cols
        
        # Storage organization: list of page sets
        # Each page set is a list of Pages, one per column
        self.base_pages = []
        self.tail_pages = []
        
        # Initialize first page sets
        self._create_new_base_page_set()
        self._create_new_tail_page_set()
        
        # RID management
        self.next_base_rid = 1
        self.next_tail_rid = (1 << 63)  # Start tail RIDs at 2^63
        
        # Page directory: RID -> (is_tail, page_set_idx, offset)
        self.page_directory = {}
        
        # Primary key index: key -> base RID
        self.key_to_rid = {}
        
        # Deleted RIDs (marked with special value)
        self.deleted_rids = set()
        
        # Index for columns
        self.index = Index(self)
        
        # Merge-related data structures
        # TPS (Tail Page Sequence Number) per base page set: tracks last merged tail RID
        # TPS is the RID of the last tail record that was merged into this base page set
        # Initially set to 0 (or max value if tail RIDs are decreasing)
        self.base_page_tps = {}  # page_set_idx -> TPS (last merged tail RID)
        
        # BaseRID mapping: tail_rid -> base_rid (tracks which base record a tail belongs to)
        self.tail_to_base_rid = {}
        
        # Merge lock (for thread safety)
        import threading
        self.merge_lock = threading.Lock()
        self.merge_in_progress = False
        
        # Page write locks (for thread safety during concurrent writes)
        self.base_write_lock = threading.Lock()
        self.tail_write_lock = threading.Lock()
        
        # Bufferpool support (optional)
        self.bufferpool = None
        self.bufferpool_strategy = bufferpool_strategy
        self.bufferpool_size = bufferpool_size
        self.table_path = None

    def _create_new_base_page_set(self):
        """Create a new set of base pages (one per column including metadata)"""
        page_set = [Page() for _ in range(self.total_columns)]
        self.base_pages.append(page_set)
        return len(self.base_pages) - 1

    def _create_new_tail_page_set(self):
        """Create a new set of tail pages (one per column including metadata)"""
        page_set = [Page() for _ in range(self.total_columns)]
        self.tail_pages.append(page_set)
        return len(self.tail_pages) - 1

    def _get_current_base_page_set(self):
        """Get current base page set for writing, creating a new one if needed"""
        if not self.base_pages:
            return None, None
        
        current_set = self.base_pages[-1]
        page_set_idx = len(self.base_pages) - 1
        
        # Check if current set has capacity
        if not current_set[0].has_capacity():
            page_set_idx = self._create_new_base_page_set()
            current_set = self.base_pages[page_set_idx]
        
        return current_set, page_set_idx

    def _get_current_tail_page_set(self):
        """Get current tail page set for writing, creating a new one if needed"""
        if not self.tail_pages:
            return None, None
        
        current_set = self.tail_pages[-1]
        page_set_idx = len(self.tail_pages) - 1
        
        # Check if current set has capacity
        if not current_set[0].has_capacity():
            page_set_idx = self._create_new_tail_page_set()
            current_set = self.tail_pages[page_set_idx]
        
        return current_set, page_set_idx

    def _read_record(self, rid):
        """
        Read all columns of a record given its RID.
        Returns tuple: (metadata_dict, user_columns_list)
        """
        if rid not in self.page_directory:
            return None, None
        
        is_tail, page_set_idx, offset = self.page_directory[rid]
        
        # Use bufferpool if available, otherwise use direct page access
        if self.bufferpool:
            # Get pages from bufferpool
            page_set = []
            for col_idx in range(self.total_columns):
                page = self.bufferpool.get_page(page_set_idx, col_idx, is_tail, pin=True)
                if page is None:
                    return None, None
                page_set.append(page)
        else:
            # Direct page access (backward compatible)
            if is_tail:
                if page_set_idx >= len(self.tail_pages) or page_set_idx < 0:
                    return None, None
                page_set = self.tail_pages[page_set_idx]
                if page_set is None or len(page_set) < self.total_columns:
                    return None, None
            else:
                if page_set_idx >= len(self.base_pages) or page_set_idx < 0:
                    return None, None
                page_set = self.base_pages[page_set_idx]
                if page_set is None or len(page_set) < self.total_columns:
                    return None, None
        
        # Read metadata
        metadata = {
            'indirection': page_set[INDIRECTION_COLUMN].read(offset),
            'rid': page_set[RID_COLUMN].read(offset),
            'timestamp': page_set[TIMESTAMP_COLUMN].read(offset),
            'schema_encoding': page_set[SCHEMA_ENCODING_COLUMN].read(offset)
        }
        
        # Read user columns
        user_columns = []
        for i in range(self.num_metadata_cols, self.total_columns):
            user_columns.append(page_set[i].read(offset))
        
        # Unpin pages if using bufferpool
        if self.bufferpool:
            for col_idx in range(self.total_columns):
                self.bufferpool.unpin_page(page_set_idx, col_idx, is_tail)
        
        return metadata, user_columns
    
    def _get_base_rid_for_tail(self, tail_rid):
        """Get the base RID for a given tail RID"""
        # First check our mapping
        if tail_rid in self.tail_to_base_rid:
            return self.tail_to_base_rid[tail_rid]
        
        # Fallback: follow indirection chain to find base
        # This is less efficient but works if mapping is missing
        current_rid = tail_rid
        visited = set()
        while current_rid in self.page_directory:
            if current_rid in visited:
                break  # Cycle detection
            visited.add(current_rid)
            
            is_tail, page_set_idx, offset = self.page_directory[current_rid]
            if not is_tail:
                return current_rid  # Found base record
            
            # Follow indirection
            page_set = self.tail_pages[page_set_idx]
            indirection = page_set[INDIRECTION_COLUMN].read(offset)
            if indirection == 0:
                break
            current_rid = indirection
        
        return None

    def _write_base_record(self, rid, columns, indirection=0, schema_encoding=0):
        """
        Write a base record to base pages.
        Returns True if successful, False otherwise.
        """
        with self.base_write_lock:
            page_set, page_set_idx = self._get_current_base_page_set()
            if page_set is None:
                return False
            
            timestamp = int(time())
            
            # Prepare all values: metadata + user data
            values = [indirection, rid, timestamp, schema_encoding] + list(columns)
            
            # Write to all column pages
            offset = None
            for col_idx, value in enumerate(values):
                if self.bufferpool:
                    # Get or create page from bufferpool
                    page = self.bufferpool.get_page(page_set_idx, col_idx, False, pin=True)
                    if page is None:
                        # Create new page if needed
                        from lstore.page import Page
                        page = Page()
                        # Ensure page_set structure exists
                        while page_set_idx >= len(self.base_pages):
                            self._create_new_base_page_set()
                        if col_idx >= len(self.base_pages[page_set_idx]):
                            # Extend page set if needed
                            for _ in range(col_idx - len(self.base_pages[page_set_idx]) + 1):
                                self.base_pages[page_set_idx].append(Page())
                        self.base_pages[page_set_idx][col_idx] = page
                        self.bufferpool.put_page(page_set_idx, col_idx, False, page, dirty=True)
                    
                    curr_offset = page.write(value)
                    if curr_offset is not None:
                        self.bufferpool.put_page(page_set_idx, col_idx, False, page, dirty=True)
                else:
                    curr_offset = page_set[col_idx].write(value)
                
                if offset is None:
                    offset = curr_offset
            
            # Unpin pages if using bufferpool
            if self.bufferpool:
                for col_idx in range(self.total_columns):
                    self.bufferpool.unpin_page(page_set_idx, col_idx, False)
            
            # Update page directory
            self.page_directory[rid] = (False, page_set_idx, offset)
            
            return True

    def _write_tail_record(self, rid, columns, indirection=0, schema_encoding=0, base_rid=None):
        """
        Write a tail record to tail pages.
        base_rid: The RID of the base record this tail belongs to (for merge tracking)
        Returns True if successful, False otherwise.
        """
        with self.tail_write_lock:
            page_set, page_set_idx = self._get_current_tail_page_set()
            if page_set is None:
                return False
            
            timestamp = int(time())
            
            # Prepare all values: metadata + user data
            values = [indirection, rid, timestamp, schema_encoding] + list(columns)
            
            # Write to all column pages
            offset = None
            for col_idx, value in enumerate(values):
                if self.bufferpool:
                    # Get or create page from bufferpool
                    page = self.bufferpool.get_page(page_set_idx, col_idx, True, pin=True)
                    if page is None:
                        # Create new page if needed
                        from lstore.page import Page
                        page = Page()
                        # Ensure page_set structure exists
                        while page_set_idx >= len(self.tail_pages):
                            self._create_new_tail_page_set()
                        if col_idx >= len(self.tail_pages[page_set_idx]):
                            # Extend page set if needed
                            for _ in range(col_idx - len(self.tail_pages[page_set_idx]) + 1):
                                self.tail_pages[page_set_idx].append(Page())
                        self.tail_pages[page_set_idx][col_idx] = page
                        self.bufferpool.put_page(page_set_idx, col_idx, True, page, dirty=True)
                    
                    curr_offset = page.write(value)
                    if curr_offset is not None:
                        self.bufferpool.put_page(page_set_idx, col_idx, True, page, dirty=True)
                else:
                    curr_offset = page_set[col_idx].write(value)
                
                if offset is None:
                    offset = curr_offset
            
            # Unpin pages if using bufferpool
            if self.bufferpool:
                for col_idx in range(self.total_columns):
                    self.bufferpool.unpin_page(page_set_idx, col_idx, True)
            
            # Update page directory
            self.page_directory[rid] = (True, page_set_idx, offset)
            
            # Track BaseRID for merge process
            if base_rid is not None:
                self.tail_to_base_rid[rid] = base_rid
            
            return True

    def _update_base_metadata(self, rid, indirection=None, schema_encoding=None, timestamp=None):
        """Update metadata columns of a base record"""
        if rid not in self.page_directory:
            return False
        
        is_tail, page_set_idx, offset = self.page_directory[rid]
        if is_tail:
            return False  # Can only update base records
        
        if self.bufferpool:
            # Get pages from bufferpool
            if indirection is not None:
                page = self.bufferpool.get_page(page_set_idx, INDIRECTION_COLUMN, False, pin=True)
                if page:
                    page.update(offset, indirection)
                    self.bufferpool.put_page(page_set_idx, INDIRECTION_COLUMN, False, page, dirty=True)
                    self.bufferpool.unpin_page(page_set_idx, INDIRECTION_COLUMN, False)
            
            if schema_encoding is not None:
                page = self.bufferpool.get_page(page_set_idx, SCHEMA_ENCODING_COLUMN, False, pin=True)
                if page:
                    page.update(offset, schema_encoding)
                    self.bufferpool.put_page(page_set_idx, SCHEMA_ENCODING_COLUMN, False, page, dirty=True)
                    self.bufferpool.unpin_page(page_set_idx, SCHEMA_ENCODING_COLUMN, False)
            
            if timestamp is not None:
                page = self.bufferpool.get_page(page_set_idx, TIMESTAMP_COLUMN, False, pin=True)
                if page:
                    page.update(offset, timestamp)
                    self.bufferpool.put_page(page_set_idx, TIMESTAMP_COLUMN, False, page, dirty=True)
                    self.bufferpool.unpin_page(page_set_idx, TIMESTAMP_COLUMN, False)
        else:
            # Direct page access (backward compatible)
            page_set = self.base_pages[page_set_idx]
            
            if indirection is not None:
                page_set[INDIRECTION_COLUMN].update(offset, indirection)
            
            if schema_encoding is not None:
                page_set[SCHEMA_ENCODING_COLUMN].update(offset, schema_encoding)
            
            if timestamp is not None:
                page_set[TIMESTAMP_COLUMN].update(offset, timestamp)
        
        return True

    def serialize_to_disk(self, path):
        """Serialize table to disk files"""
        import os
        import struct
        
        # Flush bufferpool if available
        if self.bufferpool:
            self.bufferpool.flush_all()
        
        table_dir = os.path.join(path, self.name)
        os.makedirs(table_dir, exist_ok=True)
        
        # Save metadata
        meta_file = os.path.join(table_dir, 'meta.bin')
        with open(meta_file, 'wb') as f:
            # Write: num_columns, key, next_base_rid, next_tail_rid
            # IIQQ = 4 + 4 + 8 + 8 = 24 bytes
            f.write(struct.pack('IIQQ', self.num_columns, self.key, self.next_base_rid, self.next_tail_rid))
            
            # Write page_directory: RID -> (is_tail, page_set_idx, offset)
            f.write(struct.pack('I', len(self.page_directory)))
            for rid, (is_tail, page_set_idx, offset) in self.page_directory.items():
                # Convert signed RID to unsigned for storage
                rid_to_store = rid if rid >= 0 else (rid & 0xFFFFFFFFFFFFFFFF)
                # Q?II = 20 bytes (Q=8, ?=1 with 7 padding, I=4, I=4)
                f.write(struct.pack('Q?II', rid_to_store, is_tail, page_set_idx, offset))
            
            # Write key_to_rid
            f.write(struct.pack('I', len(self.key_to_rid)))
            for key, rid in self.key_to_rid.items():
                # Convert signed RID to unsigned for storage
                rid_to_store = rid if rid >= 0 else (rid & 0xFFFFFFFFFFFFFFFF)
                f.write(struct.pack('QQ', key, rid_to_store))
            
            # Write deleted_rids
            f.write(struct.pack('I', len(self.deleted_rids)))
            for rid in self.deleted_rids:
                # Convert signed RID to unsigned for storage
                rid_to_store = rid if rid >= 0 else (rid & 0xFFFFFFFFFFFFFFFF)
                f.write(struct.pack('Q', rid_to_store))
            
            # Write tail_to_base_rid mapping
            f.write(struct.pack('I', len(self.tail_to_base_rid)))
            for tail_rid, base_rid in self.tail_to_base_rid.items():
                tail_rid_store = tail_rid if tail_rid >= 0 else (tail_rid & 0xFFFFFFFFFFFFFFFF)
                base_rid_store = base_rid if base_rid >= 0 else (base_rid & 0xFFFFFFFFFFFFFFFF)
                f.write(struct.pack('QQ', tail_rid_store, base_rid_store))
            
            # Write base_page_tps (TPS per page set)
            f.write(struct.pack('I', len(self.base_page_tps)))
            for ps_idx, tps in self.base_page_tps.items():
                tps_store = tps if tps >= 0 else (tps & 0xFFFFFFFFFFFFFFFF)
                f.write(struct.pack('IQ', ps_idx, tps_store))
        
        # Save base pages
        base_dir = os.path.join(table_dir, 'base')
        os.makedirs(base_dir, exist_ok=True)
        for page_set_idx, page_set in enumerate(self.base_pages):
            for col_idx, page in enumerate(page_set):
                if page is not None:
                    page_file = os.path.join(base_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                    with open(page_file, 'wb') as f:
                        f.write(page.serialize())
        
        # Save tail pages
        tail_dir = os.path.join(table_dir, 'tail')
        os.makedirs(tail_dir, exist_ok=True)
        for page_set_idx, page_set in enumerate(self.tail_pages):
            for col_idx, page in enumerate(page_set):
                if page is not None:
                    page_file = os.path.join(tail_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                    with open(page_file, 'wb') as f:
                        f.write(page.serialize())
    
    def deserialize_from_disk(self, path):
        """Deserialize table from disk files"""
        import os
        import struct
        
        self.table_path = path
        
        # Initialize bufferpool if strategy is set
        if BUFFERPOOL_AVAILABLE and self.bufferpool_strategy:
            if self.bufferpool_strategy == 'LRU':
                self.bufferpool = LRUBufferPool(self.bufferpool_size, self, path)
            elif self.bufferpool_strategy == 'Clock':
                self.bufferpool = ClockBufferPool(self.bufferpool_size, self, path)
            elif self.bufferpool_strategy == 'FIFO':
                self.bufferpool = FIFOBufferPool(self.bufferpool_size, self, path)
        
        table_dir = os.path.join(path, self.name)
        if not os.path.exists(table_dir):
            return False
        
        # Load metadata
        meta_file = os.path.join(table_dir, 'meta.bin')
        if not os.path.exists(meta_file):
            return False
        
        with open(meta_file, 'rb') as f:
            # Read: num_columns, key, next_base_rid, next_tail_rid
            # IIQQ = 24 bytes
            data = f.read(24)
            if len(data) < 24:
                return False
            self.num_columns, self.key, self.next_base_rid, self.next_tail_rid = struct.unpack('IIQQ', data)
            self.num_metadata_cols = 4
            self.total_columns = self.num_columns + self.num_metadata_cols
            
            # Read page_directory
            data = f.read(4)
            if len(data) < 4:
                return False
            dir_size = struct.unpack('I', data)[0]
            self.page_directory = {}
            for _ in range(dir_size):
                data = f.read(20)  # Q?II = 20 bytes (with alignment padding)
                if len(data) < 20:
                    return False
                rid, is_tail, page_set_idx, offset = struct.unpack('Q?II', data)
                # Convert unsigned RID back to signed if needed (for tail RIDs)
                if rid > 0x7FFFFFFFFFFFFFFF:
                    rid = rid - 0x10000000000000000
                self.page_directory[rid] = (is_tail, page_set_idx, offset)
            
            # Read key_to_rid
            data = f.read(4)
            if len(data) < 4:
                return False
            key_size = struct.unpack('I', data)[0]
            self.key_to_rid = {}
            for _ in range(key_size):
                data = f.read(16)  # 8+8 bytes
                if len(data) < 16:
                    return False
                key, rid = struct.unpack('QQ', data)
                # Convert unsigned RID back to signed if needed
                if rid > 0x7FFFFFFFFFFFFFFF:
                    rid = rid - 0x10000000000000000
                self.key_to_rid[key] = rid
            
            # Read deleted_rids
            data = f.read(4)
            if len(data) < 4:
                return False
            del_size = struct.unpack('I', data)[0]
            self.deleted_rids = set()
            for _ in range(del_size):
                data = f.read(8)
                if len(data) < 8:
                    return False
                rid = struct.unpack('Q', data)[0]
                # Convert unsigned RID back to signed if needed
                if rid > 0x7FFFFFFFFFFFFFFF:
                    rid = rid - 0x10000000000000000
                self.deleted_rids.add(rid)
            
            # Read tail_to_base_rid mapping
            data = f.read(4)
            if len(data) < 4:
                return False
            tail_map_size = struct.unpack('I', data)[0]
            self.tail_to_base_rid = {}
            for _ in range(tail_map_size):
                data = f.read(16)
                if len(data) < 16:
                    return False
                tail_rid, base_rid = struct.unpack('QQ', data)
                # Convert unsigned RIDs back to signed if needed
                if tail_rid > 0x7FFFFFFFFFFFFFFF:
                    tail_rid = tail_rid - 0x10000000000000000
                if base_rid > 0x7FFFFFFFFFFFFFFF:
                    base_rid = base_rid - 0x10000000000000000
                self.tail_to_base_rid[tail_rid] = base_rid
            
            # Read base_page_tps
            data = f.read(4)
            if len(data) < 4:
                return False
            tps_size = struct.unpack('I', data)[0]
            self.base_page_tps = {}
            for _ in range(tps_size):
                data = f.read(16)  # IQ = 16 bytes (with alignment padding)
                if len(data) < 16:
                    return False
                ps_idx, tps = struct.unpack('IQ', data)
                # Convert unsigned TPS back to signed if needed
                if tps > 0x7FFFFFFFFFFFFFFF:
                    tps = tps - 0x10000000000000000
                self.base_page_tps[ps_idx] = tps
        
        # Load base pages (skip if using bufferpool - lazy loading)
        base_dir = os.path.join(table_dir, 'base')
        self.base_pages = []
        if not self.bufferpool and os.path.exists(base_dir):
            page_set_idx = 0
            while True:
                page_set = []
                col_idx = 0
                page_file = os.path.join(base_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                if not os.path.exists(page_file):
                    break
                while os.path.exists(page_file):
                    page = Page()
                    with open(page_file, 'rb') as pf:
                        page_data = pf.read()
                        if not page.deserialize(page_data):
                            return False
                    page_set.append(page)
                    col_idx += 1
                    page_file = os.path.join(base_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                if page_set:
                    self.base_pages.append(page_set)
                    page_set_idx += 1
                else:
                    break
        elif self.bufferpool:
            # With bufferpool, initialize empty page sets structure for compatibility
            # Pages will be loaded on-demand
            if os.path.exists(base_dir):
                page_set_idx = 0
                while True:
                    page_file = os.path.join(base_dir, f'ps{page_set_idx}_col0.bin')
                    if not os.path.exists(page_file):
                        break
                    # Count columns for this page set
                    col_idx = 0
                    while os.path.exists(os.path.join(base_dir, f'ps{page_set_idx}_col{col_idx}.bin')):
                        col_idx += 1
                    if col_idx > 0:
                        # Create empty page set structure
                        self.base_pages.append([None] * col_idx)
                        page_set_idx += 1
                    else:
                        break
        
        # Load tail pages (skip if using bufferpool - lazy loading)
        tail_dir = os.path.join(table_dir, 'tail')
        self.tail_pages = []
        if not self.bufferpool and os.path.exists(tail_dir):
            page_set_idx = 0
            while True:
                page_set = []
                col_idx = 0
                page_file = os.path.join(tail_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                if not os.path.exists(page_file):
                    break
                while os.path.exists(page_file):
                    page = Page()
                    with open(page_file, 'rb') as pf:
                        page_data = pf.read()
                        if not page.deserialize(page_data):
                            return False
                    page_set.append(page)
                    col_idx += 1
                    page_file = os.path.join(tail_dir, f'ps{page_set_idx}_col{col_idx}.bin')
                if page_set:
                    self.tail_pages.append(page_set)
                    page_set_idx += 1
                else:
                    break
        elif self.bufferpool:
            # With bufferpool, initialize empty page sets structure for compatibility
            # Pages will be loaded on-demand
            if os.path.exists(tail_dir):
                page_set_idx = 0
                while True:
                    page_file = os.path.join(tail_dir, f'ps{page_set_idx}_col0.bin')
                    if not os.path.exists(page_file):
                        break
                    # Count columns for this page set
                    col_idx = 0
                    while os.path.exists(os.path.join(tail_dir, f'ps{page_set_idx}_col{col_idx}.bin')):
                        col_idx += 1
                    if col_idx > 0:
                        # Create empty page set structure
                        self.tail_pages.append([None] * col_idx)
                        page_set_idx += 1
                    else:
                        break
        
        # Rebuild indices (not persisted, must be rebuilt)
        self.index = Index(self)
        # Primary key index already created in Index.__init__
        # Populate primary key index with existing data
        for key, rid in self.key_to_rid.items():
            if rid not in self.deleted_rids:
                self.index.insert_entry(self.key, key, rid)
        
        return True

    def merge(self, page_set_idx=None):
        """
        Merge tail pages with base pages for the specified page set.
        If page_set_idx is None, merges all base page sets.
        
        Process:
        1. Load copy of base pages into memory
        2. Iterate tail records in reverse order (by RID, decreasing)
        3. Apply latest tail records to base pages
        4. Update page directory atomically
        5. Update TPS (Tail Page Sequence Number)
        """
        with self.merge_lock:
            if self.merge_in_progress:
                return False  # Merge already in progress
            self.merge_in_progress = True
        
        try:
            # Determine which page sets to merge
            if page_set_idx is not None:
                page_sets_to_merge = [page_set_idx]
            else:
                page_sets_to_merge = list(range(len(self.base_pages)))
            
            for ps_idx in page_sets_to_merge:
                if ps_idx >= len(self.base_pages):
                    continue
                
                # Create a copy of base pages for this page set
                merged_base_pages = []
                for col_idx, page in enumerate(self.base_pages[ps_idx]):
                    new_page = Page()
                    # Copy all data
                    for offset in range(page.num_records):
                        value = page.read(offset)
                        new_page.write(value)
                    merged_base_pages.append(new_page)
                
                # Get TPS for this page set (last merged tail RID)
                current_tps = self.base_page_tps.get(ps_idx, 0)
                
                # Collect all tail records that belong to base records in this page set
                # and that haven't been merged yet (RID > current_tps, since tail RIDs decrease)
                tail_records_to_merge = []
                
                for tail_rid, base_rid in self.tail_to_base_rid.items():
                    # Check if this tail belongs to a base record in this page set
                    if base_rid not in self.page_directory:
                        continue
                    
                    is_tail, base_ps_idx, base_offset = self.page_directory[base_rid]
                    if is_tail or base_ps_idx != ps_idx:
                        continue
                    
                    # Check if tail hasn't been merged yet
                    # Since tail RIDs decrease, tail_rid > current_tps means not merged
                    if tail_rid > current_tps:
                        tail_records_to_merge.append((tail_rid, base_rid))
                
                # Sort by tail RID in descending order (latest first)
                tail_records_to_merge.sort(key=lambda x: x[0], reverse=True)
                
                # Track which base records we've updated (to skip older tail records)
                base_rids_updated = set()
                new_tps = current_tps
                
                # Apply tail records to merged base pages
                # NOTE: This will break versioning as it overwrites original base data
                for tail_rid, base_rid in tail_records_to_merge:
                    # Skip if we've already applied a newer tail for this base record
                    if base_rid in base_rids_updated:
                        continue
                    
                    # Skip deleted records
                    if base_rid in self.deleted_rids:
                        continue
                    
                    # Read tail record
                    if tail_rid not in self.page_directory:
                        continue
                    
                    tail_is_tail, tail_ps_idx, tail_offset = self.page_directory[tail_rid]
                    if not tail_is_tail:
                        continue
                    
                    tail_page_set = self.tail_pages[tail_ps_idx]
                    tail_metadata, tail_columns = self._read_record(tail_rid)
                    if tail_metadata is None:
                        continue
                    
                    # Find base record offset in merged pages
                    if base_rid not in self.page_directory:
                        continue
                    
                    _, base_ps_idx, base_offset = self.page_directory[base_rid]
                    if base_ps_idx != ps_idx:
                        continue
                    
                    # Update merged base pages with tail record data
                    # Update all columns (cumulative approach)
                    for col_idx in range(self.num_metadata_cols, self.total_columns):
                        user_col_idx = col_idx - self.num_metadata_cols
                        if user_col_idx < len(tail_columns):
                            merged_base_pages[col_idx].update(base_offset, tail_columns[user_col_idx])
                    
                    # Keep indirection pointer for versioning (don't set to 0)
                    # merged_base_pages[INDIRECTION_COLUMN].update(base_offset, 0)
                    
                    # Mark this base record as updated
                    base_rids_updated.add(base_rid)
                    
                    # Update TPS to the smallest (oldest) tail RID we've merged
                    # Since tail RIDs decrease (2^63 -> 0), smaller RID = older
                    # We want to track the oldest (smallest) merged tail RID
                    if new_tps == 0 or tail_rid < new_tps:
                        new_tps = tail_rid
                
                # Atomically update page directory and replace base pages
                # This happens on main thread to avoid contention
                with self.merge_lock:
                    # Replace base pages with merged version
                    self.base_pages[ps_idx] = merged_base_pages
                    
                    # Update TPS
                    self.base_page_tps[ps_idx] = new_tps
                    
                    # Page directory doesn't need updates since we keep indirection
            
            return True
            
        finally:
            with self.merge_lock:
                self.merge_in_progress = False
    
    def __merge(self):
        """Legacy method name - calls merge()"""
        return self.merge()
    
    def compact(self, page_set_idx=None):
        """
        Compact pages by removing gaps from deleted records.
        This improves space utilization by packing active records together.
        BONUS: Handles underutilized pages due to deletes.
        
        :param page_set_idx: Specific page set to compact, or None for all
        :return: Number of records compacted
        """
        with self.merge_lock:
            if self.merge_in_progress:
                return 0  # Don't compact during merge
        
        compacted_count = 0
        
        # Determine which page sets to compact
        if page_set_idx is not None:
            page_sets_to_compact = [page_set_idx]
        else:
            page_sets_to_compact = list(range(len(self.base_pages)))
        
        for ps_idx in page_sets_to_compact:
            if ps_idx >= len(self.base_pages):
                continue
            
            # Get all active (non-deleted) RIDs in this page set
            active_rids = []
            for rid, (is_tail, ps_idx_check, offset) in self.page_directory.items():
                if is_tail or ps_idx_check != ps_idx:
                    continue
                if rid not in self.deleted_rids:
                    active_rids.append((rid, offset))
            
            if not active_rids:
                continue  # No active records in this page set
            
            # Sort by offset to maintain order
            active_rids.sort(key=lambda x: x[1])
            
            # Create new compacted pages
            compacted_pages = []
            for col_idx in range(self.total_columns):
                compacted_pages.append(Page())
            
            # Map old offsets to new offsets
            offset_map = {}
            new_offset = 0
            
            # Copy active records to new pages
            for rid, old_offset in active_rids:
                # Read all columns from old pages
                values = []
                for col_idx in range(self.total_columns):
                    if self.bufferpool:
                        page = self.bufferpool.get_page(ps_idx, col_idx, False, pin=True)
                        if page:
                            value = page.read(old_offset)
                            values.append(value)
                            self.bufferpool.unpin_page(ps_idx, col_idx, False)
                    else:
                        if ps_idx < len(self.base_pages) and col_idx < len(self.base_pages[ps_idx]):
                            value = self.base_pages[ps_idx][col_idx].read(old_offset)
                            values.append(value)
                
                # Write to new compacted pages
                for col_idx, value in enumerate(values):
                    if value is not None:
                        compacted_pages[col_idx].write(value)
                
                # Update offset mapping
                offset_map[old_offset] = new_offset
                new_offset += 1
                compacted_count += 1
            
            # Update page directory with new offsets
            for rid, (is_tail, ps_idx_check, old_offset) in list(self.page_directory.items()):
                if is_tail or ps_idx_check != ps_idx:
                    continue
                if rid not in self.deleted_rids and old_offset in offset_map:
                    new_offset = offset_map[old_offset]
                    self.page_directory[rid] = (False, ps_idx, new_offset)
            
            # Replace old pages with compacted pages
            if self.bufferpool:
                # Flush old pages and update bufferpool
                for col_idx in range(self.total_columns):
                    self.bufferpool.flush_page(ps_idx, col_idx, False)
                    self.bufferpool.put_page(ps_idx, col_idx, False, compacted_pages[col_idx], dirty=True)
            else:
                self.base_pages[ps_idx] = compacted_pages
        
        return compacted_count

