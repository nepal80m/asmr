from lstore.table import Table, Record
from lstore.index import Index
from lstore.lock_manager import get_lock_manager, LockType
import threading

# Thread-local storage for transaction ID counter
_transaction_counter = 0
_transaction_counter_lock = threading.Lock()

def _get_next_transaction_id():
    """Generate unique transaction ID"""
    global _transaction_counter
    with _transaction_counter_lock:
        _transaction_counter += 1
        return _transaction_counter

class Transaction:

    """
    # Creates a transaction object.
    """
    def __init__(self):
        self.queries = []
        self.transaction_id = _get_next_transaction_id()
        
        # Track operations for rollback
        self.operations = []  # List of (operation_type, table, data) tuples
        
        # Lock manager
        self.lock_manager = get_lock_manager()
        
        # Locked RIDs
        self.locked_rids = set()
        
        # Track tables involved in transaction
        self.tables = set()

    """
    # Adds the given query to this transaction
    # Example:
    # q = Query(grades_table)
    # t = Transaction()
    # t.add_query(q.update, grades_table, 0, *[None, 1, None, 2, None])
    """
    def add_query(self, query, table, *args):
        self.queries.append((query, table, args))
        self.tables.add(table)
        
    # If you choose to implement this differently this method must still return True if transaction commits or False on abort
    def run(self):
        """
        Execute all queries in the transaction
        Acquires locks as needed and rolls back on failure
        """
        try:
            for query, table, args in self.queries:
                # Execute query with transaction context
                result = query(*args, _transaction=self)
                
                # If the query has failed the transaction should abort
                if result == False:
                    return self.abort()
            
            return self.commit()
        except Exception as e:
            # Any exception causes abort
            return self.abort()
    
    def acquire_lock(self, rid, lock_type):
        """
        Acquire a lock for this transaction
        Returns True if successful, False otherwise
        """
        success = self.lock_manager.acquire_lock(self.transaction_id, rid, lock_type)
        if success:
            self.locked_rids.add(rid)
        return success
    
    def log_operation(self, operation_type, table, data):
        """
        Log an operation for potential rollback
        operation_type: 'insert', 'update', 'delete'
        data: operation-specific data needed for rollback
        """
        self.operations.append((operation_type, table, data))
    
    def abort(self):
        """
        Abort transaction and rollback all changes
        """
        try:
            # Rollback operations in reverse order
            for operation_type, table, data in reversed(self.operations):
                try:
                    if operation_type == 'insert':
                        # Rollback insert: remove record
                        rid = data['rid']
                        primary_key = data['primary_key']
                        
                        # Remove from key mapping
                        if primary_key in table.key_to_rid:
                            del table.key_to_rid[primary_key]
                        
                        # Mark as deleted
                        table.deleted_rids.add(rid)
                        
                        # Remove from indices
                        columns = data.get('columns', [])
                        for col_idx, value in enumerate(columns):
                            if col_idx < len(table.index.indices) and table.index.indices[col_idx] is not None:
                                table.index.delete_entry(col_idx, value, rid)
                    
                    elif operation_type == 'update':
                        # Rollback update: restore previous indirection
                        rid = data['rid']
                        old_indirection = data['old_indirection']
                        old_schema = data['old_schema']
                        new_tail_rid = data.get('new_tail_rid')
                        
                        # Restore base record's old indirection
                        table._update_base_metadata(
                            rid,
                            indirection=old_indirection,
                            schema_encoding=old_schema
                        )
                        
                        # Mark new tail record as deleted (if one was created)
                        if new_tail_rid:
                            table.deleted_rids.add(new_tail_rid)
                            if new_tail_rid in table.page_directory:
                                del table.page_directory[new_tail_rid]
                            if new_tail_rid in table.tail_to_base_rid:
                                del table.tail_to_base_rid[new_tail_rid]
                        
                        # Restore key mapping if primary key was changed
                        if 'old_primary_key' in data and 'new_primary_key' in data:
                            old_pk = data['old_primary_key']
                            new_pk = data['new_primary_key']
                            if new_pk != old_pk:
                                # Remove new key
                                if new_pk in table.key_to_rid:
                                    del table.key_to_rid[new_pk]
                                # Restore old key
                                table.key_to_rid[old_pk] = rid
                                # Update indices
                                table.index.delete_entry(table.key, new_pk, rid)
                                table.index.insert_entry(table.key, old_pk, rid)
                    
                    elif operation_type == 'delete':
                        # Rollback delete: restore record
                        rid = data['rid']
                        primary_key = data['primary_key']
                        
                        # Remove from deleted set
                        if rid in table.deleted_rids:
                            table.deleted_rids.remove(rid)
                        
                        # Restore key mapping
                        table.key_to_rid[primary_key] = rid
                        
                        # Restore in indices
                        columns = data.get('columns', [])
                        for col_idx, value in enumerate(columns):
                            if col_idx < len(table.index.indices) and table.index.indices[col_idx] is not None:
                                table.index.insert_entry(col_idx, value, rid)
                
                except Exception as e:
                    # Continue rolling back even if one operation fails
                    pass
        finally:
            # Release all locks
            self.lock_manager.release_all_locks(self.transaction_id)
            self.locked_rids.clear()
        
        return False
    
    def commit(self):
        """
        Commit transaction - make all changes permanent
        """
        try:
            # In our implementation, changes are already written to table
            # Just need to release locks
            self.lock_manager.release_all_locks(self.transaction_id)
            self.locked_rids.clear()
            return True
        except Exception as e:
            return False

