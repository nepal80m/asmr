"""
Lock Manager for Two-Phase Locking (2PL) concurrency control
Implements shared (read) locks and exclusive (write) locks
"""

import threading
from enum import Enum

class LockType(Enum):
    SHARED = 1    # Read lock (multiple readers allowed)
    EXCLUSIVE = 2  # Write lock (exclusive access)

class LockManager:
    def __init__(self):
        # Lock table: rid -> {'holders': set of transaction IDs, 'type': LockType, 'waiters': []}
        self.locks = {}
        
        # Transactions waiting for locks
        self.wait_graph = {}  # transaction_id -> set of transaction IDs it's waiting for
        
        # Lock to protect lock manager operations
        self.lock = threading.Lock()
        
        # Condition variables for waiting threads
        self.conditions = {}  # rid -> Condition variable
    
    def acquire_lock(self, transaction_id, rid, lock_type):
        """
        Acquire a lock on a record
        Returns True if lock acquired, False if deadlock detected or timeout
        """
        with self.lock:
            # Check if transaction already holds this lock
            if rid in self.locks:
                lock_info = self.locks[rid]
                if transaction_id in lock_info['holders']:
                    # Already holds lock - check if upgrade needed
                    if lock_type == LockType.EXCLUSIVE and lock_info['type'] == LockType.SHARED:
                        # Need to upgrade from shared to exclusive
                        if len(lock_info['holders']) == 1:
                            # Only holder, can upgrade
                            lock_info['type'] = LockType.EXCLUSIVE
                            return True
                        else:
                            # Other holders, need to wait
                            return self._wait_for_lock(transaction_id, rid, lock_type)
                    else:
                        # Already has compatible lock
                        return True
            
            # Check if lock is available
            if rid not in self.locks or not self.locks[rid]['holders']:
                # No lock exists or no current holders
                if rid not in self.locks:
                    self.locks[rid] = {
                        'holders': set(),
                        'type': lock_type,
                        'waiters': []
                    }
                self.locks[rid]['holders'].add(transaction_id)
                self.locks[rid]['type'] = lock_type
                return True
            
            # Lock exists and is held by others
            lock_info = self.locks[rid]
            
            # Check compatibility
            if lock_type == LockType.SHARED and lock_info['type'] == LockType.SHARED:
                # Shared locks are compatible with other shared locks
                lock_info['holders'].add(transaction_id)
                return True
            
            # Incompatible lock - need to wait
            return self._wait_for_lock(transaction_id, rid, lock_type)
    
    def _wait_for_lock(self, transaction_id, rid, lock_type):
        """
        Wait for a lock to become available
        Implements deadlock detection using wait-for graph
        """
        # Check for deadlock
        if rid in self.locks:
            current_holders = self.locks[rid]['holders']
            # Check if waiting for this lock would create a cycle
            if self._would_deadlock(transaction_id, current_holders):
                return False  # Abort to break deadlock
        
        # Create condition variable if doesn't exist
        if rid not in self.conditions:
            self.conditions[rid] = threading.Condition(self.lock)
        
        # Add to waiters
        if rid not in self.locks:
            self.locks[rid] = {
                'holders': set(),
                'type': None,
                'waiters': []
            }
        self.locks[rid]['waiters'].append((transaction_id, lock_type))
        
        # Wait with timeout (to prevent indefinite waits)
        condition = self.conditions[rid]
        timeout = 5.0  # 5 second timeout
        
        # Release the main lock and wait
        wait_result = condition.wait(timeout=timeout)
        
        # Check if we got the lock
        if rid in self.locks and transaction_id in self.locks[rid]['holders']:
            # Remove from waiters if present
            self.locks[rid]['waiters'] = [
                (tid, lt) for tid, lt in self.locks[rid]['waiters'] 
                if tid != transaction_id
            ]
            return True
        
        # Timeout or didn't get lock - remove from waiters
        if rid in self.locks:
            self.locks[rid]['waiters'] = [
                (tid, lt) for tid, lt in self.locks[rid]['waiters'] 
                if tid != transaction_id
            ]
        
        return False  # Couldn't acquire lock
    
    def _would_deadlock(self, transaction_id, waiting_for_tids):
        """
        Check if waiting for the given transactions would create a deadlock
        Uses DFS to detect cycles in wait-for graph
        """
        # Build temporary wait-for graph
        temp_graph = self.wait_graph.copy()
        if transaction_id not in temp_graph:
            temp_graph[transaction_id] = set()
        temp_graph[transaction_id] = temp_graph[transaction_id].union(waiting_for_tids)
        
        # DFS to detect cycle
        visited = set()
        rec_stack = set()
        
        def has_cycle(tid):
            visited.add(tid)
            rec_stack.add(tid)
            
            if tid in temp_graph:
                for neighbor in temp_graph[tid]:
                    if neighbor not in visited:
                        if has_cycle(neighbor):
                            return True
                    elif neighbor in rec_stack:
                        return True
            
            rec_stack.remove(tid)
            return False
        
        return has_cycle(transaction_id)
    
    def release_lock(self, transaction_id, rid):
        """
        Release a lock held by a transaction
        """
        with self.lock:
            if rid not in self.locks:
                return
            
            lock_info = self.locks[rid]
            
            # Remove transaction from holders
            if transaction_id in lock_info['holders']:
                lock_info['holders'].remove(transaction_id)
            
            # If no more holders, grant lock to next waiter
            if not lock_info['holders'] and lock_info['waiters']:
                # Grant to waiters based on compatibility
                new_holders = set()
                new_type = None
                remaining_waiters = []
                
                for tid, lock_type in lock_info['waiters']:
                    if new_type is None:
                        # First waiter gets the lock
                        new_holders.add(tid)
                        new_type = lock_type
                    elif new_type == LockType.SHARED and lock_type == LockType.SHARED:
                        # Compatible shared locks
                        new_holders.add(tid)
                    else:
                        # Incompatible, keep waiting
                        remaining_waiters.append((tid, lock_type))
                
                lock_info['holders'] = new_holders
                lock_info['type'] = new_type
                lock_info['waiters'] = remaining_waiters
                
                # Notify waiting threads
                if rid in self.conditions:
                    self.conditions[rid].notify_all()
            
            # Clean up if no holders and no waiters
            if not lock_info['holders'] and not lock_info['waiters']:
                del self.locks[rid]
                if rid in self.conditions:
                    del self.conditions[rid]
    
    def release_all_locks(self, transaction_id):
        """
        Release all locks held by a transaction
        Called when transaction commits or aborts
        """
        with self.lock:
            rids_to_release = []
            
            # Find all RIDs locked by this transaction
            for rid, lock_info in self.locks.items():
                if transaction_id in lock_info['holders']:
                    rids_to_release.append(rid)
        
        # Release each lock (using release_lock which handles re-locking)
        for rid in rids_to_release:
            self.release_lock(transaction_id, rid)
    
    def has_lock(self, transaction_id, rid):
        """
        Check if transaction holds a lock on the given RID
        """
        with self.lock:
            if rid not in self.locks:
                return False
            return transaction_id in self.locks[rid]['holders']

# Global lock manager instance (shared across all transactions)
_global_lock_manager = None

def get_lock_manager():
    """Get the global lock manager instance"""
    global _global_lock_manager
    if _global_lock_manager is None:
        _global_lock_manager = LockManager()
    return _global_lock_manager

def reset_lock_manager():
    """Reset the global lock manager (for testing)"""
    global _global_lock_manager
    _global_lock_manager = LockManager()

