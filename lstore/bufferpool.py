"""
BufferPool implementation for L-Store with multiple replacement strategies.
Supports LRU, Clock, and FIFO eviction policies.
"""

from collections import OrderedDict
import threading
import os
import struct


class BufferPool:
    """
    Base class for bufferpool implementations.
    Manages page caching with lazy loading and eviction.
    """
    
    def __init__(self, max_pages=100, table=None, table_path=None):
        """
        Initialize bufferpool.
        :param max_pages: Maximum number of pages to keep in memory
        :param table: Reference to Table object
        :param table_path: Path to table directory on disk
        """
        self.max_pages = max_pages
        self.table = table
        self.table_path = table_path
        self.lock = threading.Lock()
        
        # Cache: (page_set_idx, col_idx, is_tail) -> Page
        self.cache = {}
        
        # Track which pages are dirty (modified)
        self.dirty_pages = set()
        
        # Track pin counts (pages currently in use)
        self.pin_counts = {}
        
        # Statistics
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.disk_reads = 0
        self.disk_writes = 0
    
    def _get_page_key(self, page_set_idx, col_idx, is_tail):
        """Generate key for page cache"""
        return (page_set_idx, col_idx, is_tail)
    
    def _get_page_file_path(self, page_set_idx, col_idx, is_tail):
        """Get file path for a page on disk"""
        if is_tail:
            dir_name = 'tail'
        else:
            dir_name = 'base'
        return os.path.join(self.table_path, self.table.name, dir_name, 
                          f'ps{page_set_idx}_col{col_idx}.bin')
    
    def _load_page_from_disk(self, page_set_idx, col_idx, is_tail):
        """Load a page from disk into memory"""
        page_file = self._get_page_file_path(page_set_idx, col_idx, is_tail)
        
        if not os.path.exists(page_file):
            # Page doesn't exist on disk, create empty page
            from lstore.page import Page
            return Page()
        
        from lstore.page import Page
        page = Page()
        
        with open(page_file, 'rb') as f:
            page_data = f.read()
            if not page.deserialize(page_data):
                return None
        
        self.disk_reads += 1
        return page
    
    def _write_page_to_disk(self, page_set_idx, col_idx, is_tail, page):
        """Write a page to disk"""
        page_file = self._get_page_file_path(page_set_idx, col_idx, is_tail)
        os.makedirs(os.path.dirname(page_file), exist_ok=True)
        
        with open(page_file, 'wb') as f:
            f.write(page.serialize())
        
        self.disk_writes += 1
    
    def get_page(self, page_set_idx, col_idx, is_tail, pin=False):
        """
        Get a page from cache or load from disk.
        :param pin: If True, pin the page (prevent eviction)
        :return: Page object or None if error
        """
        with self.lock:
            key = self._get_page_key(page_set_idx, col_idx, is_tail)
            
            # Check cache
            if key in self.cache:
                self.hits += 1
                if pin:
                    self.pin_counts[key] = self.pin_counts.get(key, 0) + 1
                return self.cache[key]
            
            # Cache miss - load from disk
            self.misses += 1
            page = self._load_page_from_disk(page_set_idx, col_idx, is_tail)
            
            if page is None:
                return None
            
            # Check if we need to evict
            if len(self.cache) >= self.max_pages:
                self._evict_page()
            
            # Add to cache
            self.cache[key] = page
            if pin:
                self.pin_counts[key] = 1
            
            return page
    
    def put_page(self, page_set_idx, col_idx, is_tail, page, dirty=False):
        """
        Put a page into cache (or update existing).
        :param dirty: Mark page as dirty (needs to be written to disk)
        """
        with self.lock:
            key = self._get_page_key(page_set_idx, col_idx, is_tail)
            
            # Check if we need to evict
            if key not in self.cache and len(self.cache) >= self.max_pages:
                self._evict_page()
            
            self.cache[key] = page
            
            if dirty:
                self.dirty_pages.add(key)
            elif key in self.dirty_pages and not dirty:
                # Page was written, no longer dirty
                self.dirty_pages.discard(key)
    
    def unpin_page(self, page_set_idx, col_idx, is_tail):
        """Unpin a page (allow eviction)"""
        with self.lock:
            key = self._get_page_key(page_set_idx, col_idx, is_tail)
            if key in self.pin_counts:
                self.pin_counts[key] -= 1
                if self.pin_counts[key] <= 0:
                    del self.pin_counts[key]
    
    def flush_page(self, page_set_idx, col_idx, is_tail):
        """Write a dirty page to disk and mark as clean"""
        with self.lock:
            key = self._get_page_key(page_set_idx, col_idx, is_tail)
            if key in self.cache and key in self.dirty_pages:
                page = self.cache[key]
                self._write_page_to_disk(page_set_idx, col_idx, is_tail, page)
                self.dirty_pages.discard(key)
    
    def flush_all(self):
        """Write all dirty pages to disk"""
        with self.lock:
            for key in list(self.dirty_pages):
                page_set_idx, col_idx, is_tail = key
                self.flush_page(page_set_idx, col_idx, is_tail)
    
    def _evict_page(self):
        """
        Evict a page from cache. Must be implemented by subclasses.
        This base implementation uses simple FIFO.
        """
        # Find unpinned page to evict
        for key in list(self.cache.keys()):
            if key not in self.pin_counts:
                page_set_idx, col_idx, is_tail = key
                
                # Write to disk if dirty
                if key in self.dirty_pages:
                    page = self.cache[key]
                    self._write_page_to_disk(page_set_idx, col_idx, is_tail, page)
                    self.dirty_pages.discard(key)
                
                # Remove from cache
                del self.cache[key]
                self.evictions += 1
                return
        
        # All pages are pinned - cannot evict
        # In real implementation, might want to wait or raise error
        pass
    
    def get_stats(self):
        """Get bufferpool statistics"""
        total_requests = self.hits + self.misses
        hit_rate = (self.hits / total_requests * 100) if total_requests > 0 else 0
        
        return {
            'hits': self.hits,
            'misses': self.misses,
            'hit_rate': hit_rate,
            'evictions': self.evictions,
            'disk_reads': self.disk_reads,
            'disk_writes': self.disk_writes,
            'cache_size': len(self.cache),
            'dirty_pages': len(self.dirty_pages),
            'pinned_pages': len(self.pin_counts)
        }
    
    def reset_stats(self):
        """Reset statistics"""
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.disk_reads = 0
        self.disk_writes = 0


class LRUBufferPool(BufferPool):
    """
    Least Recently Used (LRU) bufferpool.
    Evicts the page that was accessed least recently.
    """
    
    def __init__(self, max_pages=100, table=None, table_path=None):
        super().__init__(max_pages, table, table_path)
        # OrderedDict maintains insertion order (most recent at end)
        self.access_order = OrderedDict()
    
    def get_page(self, page_set_idx, col_idx, is_tail, pin=False):
        """Get page with LRU tracking"""
        key = self._get_page_key(page_set_idx, col_idx, is_tail)
        
        # Call parent to handle cache miss
        page = super().get_page(page_set_idx, col_idx, is_tail, pin)
        
        with self.lock:
            # Update access order (move to end = most recent)
            if key in self.access_order:
                # Move to end (most recent)
                self.access_order.move_to_end(key)
            else:
                # New page, add to end
                self.access_order[key] = True
        
        return page
    
    def put_page(self, page_set_idx, col_idx, is_tail, page, dirty=False):
        """Put page with LRU tracking"""
        key = self._get_page_key(page_set_idx, col_idx, is_tail)
        
        super().put_page(page_set_idx, col_idx, is_tail, page, dirty)
        
        with self.lock:
            # Update access order
            if key in self.access_order:
                self.access_order.move_to_end(key)
            else:
                self.access_order[key] = True
    
    def _evict_page(self):
        """Evict least recently used (first in OrderedDict)"""
        with self.lock:
            # Find first unpinned page in access order
            for key in list(self.access_order.keys()):
                if key not in self.pin_counts:
                    page_set_idx, col_idx, is_tail = key
                    
                    # Write to disk if dirty
                    if key in self.dirty_pages:
                        page = self.cache[key]
                        self._write_page_to_disk(page_set_idx, col_idx, is_tail, page)
                        self.dirty_pages.discard(key)
                    
                    # Remove from cache and access order
                    del self.cache[key]
                    del self.access_order[key]
                    self.evictions += 1
                    return


class ClockBufferPool(BufferPool):
    """
    Clock (Second Chance) bufferpool.
    Uses circular buffer with reference bit.
    """
    
    def __init__(self, max_pages=100, table=None, table_path=None):
        super().__init__(max_pages, table, table_path)
        # Track reference bits: key -> bool
        self.reference_bits = {}
        # Circular pointer
        self.clock_hand = 0
        # List of keys in insertion order
        self.key_list = []
    
    def get_page(self, page_set_idx, col_idx, is_tail, pin=False):
        """Get page with clock algorithm tracking"""
        key = self._get_page_key(page_set_idx, col_idx, is_tail)
        
        page = super().get_page(page_set_idx, col_idx, is_tail, pin)
        
        with self.lock:
            # Set reference bit
            if key in self.cache:
                self.reference_bits[key] = True
                if key not in self.key_list:
                    self.key_list.append(key)
        
        return page
    
    def put_page(self, page_set_idx, col_idx, is_tail, page, dirty=False):
        """Put page with clock algorithm tracking"""
        key = self._get_page_key(page_set_idx, col_idx, is_tail)
        
        super().put_page(page_set_idx, col_idx, is_tail, page, dirty)
        
        with self.lock:
            if key not in self.key_list:
                self.key_list.append(key)
            self.reference_bits[key] = True
    
    def _evict_page(self):
        """Evict using clock algorithm"""
        with self.lock:
            if not self.key_list:
                return
            
            # Start from clock hand position
            start_pos = self.clock_hand
            attempts = 0
            max_attempts = len(self.key_list) * 2  # Prevent infinite loop
            
            while attempts < max_attempts:
                if self.clock_hand >= len(self.key_list):
                    self.clock_hand = 0
                
                key = self.key_list[self.clock_hand]
                
                # Skip if pinned
                if key in self.pin_counts:
                    self.clock_hand = (self.clock_hand + 1) % len(self.key_list)
                    attempts += 1
                    continue
                
                # Check reference bit
                if self.reference_bits.get(key, False):
                    # Give second chance: clear reference bit
                    self.reference_bits[key] = False
                    self.clock_hand = (self.clock_hand + 1) % len(self.key_list)
                    attempts += 1
                else:
                    # Evict this page
                    page_set_idx, col_idx, is_tail = key
                    
                    # Write to disk if dirty
                    if key in self.dirty_pages:
                        page = self.cache[key]
                        self._write_page_to_disk(page_set_idx, col_idx, is_tail, page)
                        self.dirty_pages.discard(key)
                    
                    # Remove from cache
                    del self.cache[key]
                    if key in self.reference_bits:
                        del self.reference_bits[key]
                    self.key_list.remove(key)
                    self.evictions += 1
                    
                    # Update clock hand
                    if self.clock_hand >= len(self.key_list):
                        self.clock_hand = 0
                    return
                
                attempts += 1


class FIFOBufferPool(BufferPool):
    """
    First In First Out (FIFO) bufferpool.
    Evicts the page that was added first (oldest).
    """
    
    def __init__(self, max_pages=100, table=None, table_path=None):
        super().__init__(max_pages, table, table_path)
        # Queue of keys in insertion order
        self.queue = []
    
    def get_page(self, page_set_idx, col_idx, is_tail, pin=False):
        """Get page (FIFO doesn't change order on access)"""
        return super().get_page(page_set_idx, col_idx, is_tail, pin)
    
    def put_page(self, page_set_idx, col_idx, is_tail, page, dirty=False):
        """Put page with FIFO tracking"""
        key = self._get_page_key(page_set_idx, col_idx, is_tail)
        
        super().put_page(page_set_idx, col_idx, is_tail, page, dirty)
        
        with self.lock:
            if key not in self.queue:
                self.queue.append(key)
    
    def _evict_page(self):
        """Evict first page in queue (oldest)"""
        with self.lock:
            # Find first unpinned page in queue
            for key in list(self.queue):
                if key not in self.pin_counts:
                    page_set_idx, col_idx, is_tail = key
                    
                    # Write to disk if dirty
                    if key in self.dirty_pages:
                        page = self.cache[key]
                        self._write_page_to_disk(page_set_idx, col_idx, is_tail, page)
                        self.dirty_pages.discard(key)
                    
                    # Remove from cache and queue
                    del self.cache[key]
                    self.queue.remove(key)
                    self.evictions += 1
                    return

