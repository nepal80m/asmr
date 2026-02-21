from lstore.table import Table
import os
import threading
import time

class Database():

    def __init__(self, merge_interval=5.0):
        self.tables = {} 
        self.path = None
        self.merge_thread = None
        self.merge_interval = merge_interval  # Tunable merge frequency (seconds)
        self.merge_running = False
        self.merge_lock = threading.Lock()

    def open(self, path):
        """
        Open database from disk.
        Loads all tables from the specified path.
        Starts merge thread if tables are loaded.
        """
        self.path = path
        os.makedirs(path, exist_ok=True)
        
        # Load existing tables
        if os.path.exists(path):
            for item in os.listdir(path):
                table_path = os.path.join(path, item)
                if os.path.isdir(table_path) and os.path.exists(os.path.join(table_path, 'meta.bin')):
                    # Try to load table metadata first to get name, num_columns, key
                    import struct
                    meta_file = os.path.join(table_path, 'meta.bin')
                    with open(meta_file, 'rb') as f:
                        data = f.read(24)  # IIIQ = 24 bytes (with alignment padding)
                        if len(data) >= 24:
                            num_columns, key, _, _ = struct.unpack('IIIQ', data)
                            # Create table and then deserialize
                            table = Table(item, num_columns, key)
                            if table.deserialize_from_disk(path):
                                self.tables[item] = table
        
        # Start merge thread for background merging (only if tables exist)
        # Note: Merge thread runs periodically to merge tail records into base pages
        # DISABLED for versioning support - merge loses historical data
        # if self.tables:
        #     self.start_merge_thread()

    def close(self):
        """
        Close database and persist all tables to disk.
        Stops merge thread if running.
        """
        # Stop merge thread
        with self.merge_lock:
            self.merge_running = False
        if self.merge_thread and self.merge_thread.is_alive():
            self.merge_thread.join(timeout=2.0)
        
        # Persist all tables
        if self.path:
            for table in self.tables.values():
                table.serialize_to_disk(self.path)
    
    def _merge_worker(self):
        """Background thread worker that periodically merges tables"""
        while self.merge_running:
            try:
                time.sleep(self.merge_interval)
                if not self.merge_running:
                    break
                
                # Merge all tables
                for table in self.tables.values():
                    try:
                        table.merge()  # Merge all page sets
                    except Exception as e:
                        # Log error but continue
                        pass
            except Exception as e:
                # Log error but continue
                pass
    
    def start_merge_thread(self, interval=5.0):
        """
        Start background merge thread.
        interval: seconds between merge operations
        """
        with self.merge_lock:
            if self.merge_running:
                return  # Already running
            
            self.merge_interval = interval
            self.merge_running = True
            self.merge_thread = threading.Thread(target=self._merge_worker, daemon=True)
            self.merge_thread.start()
    
    def stop_merge_thread(self):
        """Stop background merge thread"""
        with self.merge_lock:
            self.merge_running = False
        if self.merge_thread and self.merge_thread.is_alive():
            self.merge_thread.join(timeout=2.0)

    """
    # Creates a new table
    :param name: string         #Table name
    :param num_columns: int     #Number of Columns: all columns are integer
    :param key_index: int       #Index of table key in columns
    """
    def create_table(self, name, num_columns, key_index):
        table = Table(name, num_columns, key_index)
        self.tables[name] = table
        return table

    """
    # Deletes the specified table
    """
    def drop_table(self, name):
        if name in self.tables:
            del self.tables[name]
            return True
        return False

    """
    # Returns table with the passed name
    """
    def get_table(self, name):
        return self.tables.get(name, None)
