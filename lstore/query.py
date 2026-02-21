from lstore.table import Table, Record
from lstore.index import Index
from lstore.lock_manager import get_lock_manager, LockType


class Query:
    """
    # Creates a Query object that can perform different queries on the specified table 
    Queries that fail must return False
    Queries that succeed should return the result or True
    Any query that crashes (due to exceptions) should return False
    """
    def __init__(self, table):
        self.table = table

    def insert(self, *columns, _transaction=None):
        """
        Insert a record with specified columns
        Return True upon successful insertion
        Returns False if insert fails for whatever reason
        """
        try:
            # Check if we have the right number of columns
            if len(columns) != self.table.num_columns:
                return False
            
            # Get primary key value
            primary_key = columns[self.table.key]
            
            # Acquire exclusive lock on primary key if in transaction
            if _transaction is not None:
                # Lock the primary key (use negative RID as placeholder for non-existent records)
                lock_key = primary_key  # Use primary key value as lock identifier
                if not _transaction.acquire_lock(lock_key, LockType.EXCLUSIVE):
                    return False  # Could not acquire lock
            
            # Check for duplicate key
            if primary_key in self.table.key_to_rid:
                return False
            
            # Generate new RID (with lock for thread safety)
            with self.table.base_write_lock:
                rid = self.table.next_base_rid
                self.table.next_base_rid += 1
            
            # Write base record 
            success = self.table._write_base_record(rid, columns, indirection=0, schema_encoding=0)
            if not success:
                return False
            
            # Update key to RID mapping
            self.table.key_to_rid[primary_key] = rid
            
            # Update indices - insert into primary key index
            self.table.index.insert_entry(self.table.key, primary_key, rid)
            
            # If other columns are indexed, update them too
            for col_idx, value in enumerate(columns):
                if col_idx != self.table.key and self.table.index.indices[col_idx] is not None:
                    self.table.index.insert_entry(col_idx, value, rid)
            
            # Log operation for rollback if in transaction
            if _transaction is not None:
                _transaction.log_operation('insert', self.table, {
                    'rid': rid,
                    'primary_key': primary_key,
                    'columns': list(columns)
                })
            
            return True
            
        except Exception as e:
            # print(f"Insert error: {e}")
            return False

    def select(self, search_key, search_key_index, projected_columns_index, _transaction=None):
        """
        Read matching record with specified search key
        :param search_key: the value you want to search based on
        :param search_key_index: the column index you want to search based on
        :param projected_columns_index: what columns to return. array of 1 or 0 values.
        Returns a list of Record objects upon success
        Returns False if record locked by TPL
        Assume that select will never be called on a key that doesn't exist
        """
        try:
            # Find RID(s) using index or full table scan
            rids = []
            if search_key_index == self.table.key:
                # Use primary key index
                if search_key in self.table.key_to_rid:
                    rids = [self.table.key_to_rid[search_key]]
            else:
                # Use secondary index if available
                rids = self.table.index.locate(search_key_index, search_key)
            
            # If no index or index returned empty, do full table scan
            if not rids:
                # Full table scan: iterate through all base records
                for base_rid in self.table.key_to_rid.values():
                    if base_rid in self.table.deleted_rids:
                        continue
                    metadata, base_columns = self.table._read_record(base_rid)
                    if metadata is None:
                        continue
                    
                    # Get current value (may be in tail)
                    if metadata['indirection'] != 0:
                        tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                        if tail_metadata is not None:
                            current_columns = tail_columns
                        else:
                            current_columns = base_columns
                    else:
                        current_columns = base_columns
                    
                    # Check if search column matches
                    if search_key_index < len(current_columns) and current_columns[search_key_index] == search_key:
                        rids.append(base_rid)
            
            if not rids:
                return []
            
            results = []
            for rid in rids:
                # Acquire shared lock if in transaction
                if _transaction is not None:
                    if not _transaction.acquire_lock(rid, LockType.SHARED):
                        return False  # Could not acquire lock (locked by another transaction)
                
                # Check if record is deleted
                if rid in self.table.deleted_rids:
                    continue
                
                # Read base record
                metadata, base_columns = self.table._read_record(rid)
                if metadata is None:
                    continue
                
                # Check if there are updates (follow indirection)
                # Use TPS optimization: if indirection points to a tail that's been merged, skip it
                current_columns = base_columns
                if metadata['indirection'] != 0:
                    tail_rid = metadata['indirection']
                    
                    # Check TPS optimization: if tail has been merged, use base columns directly
                    is_tail, page_set_idx, offset = self.table.page_directory.get(rid, (False, -1, -1))
                    if not is_tail and page_set_idx >= 0:
                        tps = self.table.base_page_tps.get(page_set_idx, 0)
                        # TPS comparison: tail RIDs start at 2^63 and decrease
                        # If TPS is 0, no merge has happened, so always read tail
                        # If TPS > 0, compare: tail_rid <= tps means merged (for decreasing RIDs)
                        # Handle signed/unsigned conversion for comparison
                        if tps == 0:
                            # No merge yet, read from tail
                            tail_metadata, tail_columns = self.table._read_record(tail_rid)
                            if tail_metadata is not None:
                                current_columns = tail_columns
                            else:
                                current_columns = base_columns
                        else:
                            # Compare tail_rid with TPS (both should be in same signed/unsigned format)
                            # Convert both to unsigned for comparison
                            tail_rid_unsigned = tail_rid if tail_rid >= 0 else (tail_rid & 0xFFFFFFFFFFFFFFFF)
                            tps_unsigned = tps if tps >= 0 else (tps & 0xFFFFFFFFFFFFFFFF)
                            if tail_rid_unsigned <= tps_unsigned:
                                # Tail has been merged, use base columns (which now contain merged data)
                                current_columns = base_columns
                            else:
                                # Tail hasn't been merged yet, read from tail
                                tail_metadata, tail_columns = self.table._read_record(tail_rid)
                                if tail_metadata is not None:
                                    current_columns = tail_columns
                                else:
                                    current_columns = base_columns
                    else:
                        # Fallback: read from tail record (cumulative approach - has all columns)
                        tail_metadata, tail_columns = self.table._read_record(tail_rid)
                        if tail_metadata is not None:
                            current_columns = tail_columns
                        else:
                            current_columns = base_columns
                
                # Apply projection
                projected = []
                for i, include in enumerate(projected_columns_index):
                    if include == 1:
                        projected.append(current_columns[i])
                    else:
                        projected.append(None)
                
                # Get primary key value
                primary_key = current_columns[self.table.key]
                
                # Create Record object
                record = Record(rid, primary_key, projected)
                results.append(record)
            
            return results
            
        except Exception as e:
            # print(f"Select error: {e}")
            return False

    def select_version(self, search_key, search_key_index, projected_columns_index, relative_version):
        """
        Read matching record with specified search key at a specific version
        :param search_key: the value you want to search based on
        :param search_key_index: the column index you want to search based on
        :param projected_columns_index: what columns to return. array of 1 or 0 values.
        :param relative_version: the relative version of the record you need to retrieve.
                                 0 = current, -1 = previous, -2 = two versions back, etc.
        Returns a list of Record objects upon success
        Returns False if record locked by TPL
        """
        try:
            # Find RID(s) using index
            if search_key_index == self.table.key:
                if search_key not in self.table.key_to_rid:
                    return []
                rids = [self.table.key_to_rid[search_key]]
            else:
                rids = self.table.index.locate(search_key_index, search_key)
            
            if not rids:
                return []
            
            results = []
            for rid in rids:
                if rid in self.table.deleted_rids:
                    continue
                
                # Build version chain: base + all tails
                all_versions = []  # List of (metadata, columns) tuples, includes base + tails
                
                # Read base record
                metadata, base_columns = self.table._read_record(rid)
                if metadata is None:
                    continue
                
                # Base is always version (len(tails))
                # If there are 2 tails: versions are [tail2, tail1, base] where tail2 is most recent
                
                # Follow indirection chain to build tail versions (most recent first)
                tail_versions = []
                current_rid = metadata['indirection']
                while current_rid != 0:
                    tail_metadata, tail_columns = self.table._read_record(current_rid)
                    if tail_metadata is None:
                        break
                    tail_versions.append((tail_metadata, tail_columns))
                    current_rid = tail_metadata['indirection']
                
                # Build complete version list: [most_recent_tail, ..., oldest_tail, base]
                all_versions = tail_versions + [(metadata, base_columns)]
                
                # Now select based on relative_version
                # version 0 = current version (most recent)
                # version -1 = one version back from current
                # version -2 = two versions back from current, etc.
                #
                # Example after 1 update: all_versions = [tail1, base]
                #   version 0  -> all_versions[0] = tail1 (current)
                #   version -1 -> all_versions[1] = base (previous)
                #   version -2 -> all_versions[1] = base (oldest available)
                
                if relative_version == 0:
                    # Current version (most recent) - first element
                    current_columns = all_versions[0][1]
                elif relative_version < 0:
                    # Negative index: -1 = one back (index 1)
                    #                 -2 = two back (index 2), etc.
                    version_idx = -relative_version  # Convert -1 to 1, -2 to 2, etc.
                    if version_idx < len(all_versions):
                        current_columns = all_versions[version_idx][1]
                    else:
                        # Requested version too old, return oldest available (last element)
                        current_columns = all_versions[-1][1]
                else:
                    # Positive version number > 0 (not typically used, return current)
                    current_columns = all_versions[0][1] if all_versions else base_columns
                
                # Apply projection
                projected = []
                for i, include in enumerate(projected_columns_index):
                    if include == 1:
                        projected.append(current_columns[i])
                    else:
                        projected.append(None)
                
                primary_key = current_columns[self.table.key]
                record = Record(rid, primary_key, projected)
                results.append(record)
            
            return results
            
        except Exception as e:
            # print(f"Select version error: {e}")
            return []  # Return empty list instead of False for consistency

    def update(self, primary_key, *columns, _transaction=None):
        """
        Update a record with specified key and columns
        Returns True if update is successful
        Returns False if no records exist with given key or if the target record cannot be accessed due to 2PL locking
        """
        try:
            # Check if record exists
            if primary_key not in self.table.key_to_rid:
                return False
            
            base_rid = self.table.key_to_rid[primary_key]
            
            # Acquire exclusive lock if in transaction
            if _transaction is not None:
                if not _transaction.acquire_lock(base_rid, LockType.EXCLUSIVE):
                    return False  # Could not acquire lock
            
            # Check if deleted
            if base_rid in self.table.deleted_rids:
                return False
            
            # Read current values
            metadata, base_columns = self.table._read_record(base_rid)
            if metadata is None:
                return False
            
            # If there's already a tail record, read from it (cumulative approach)
            if metadata['indirection'] != 0:
                tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                if tail_metadata is not None:
                    current_columns = list(tail_columns)
                else:
                    current_columns = list(base_columns)
            else:
                current_columns = list(base_columns)
            
            # Check if update tries to change primary key
            old_primary_key = current_columns[self.table.key]
            new_primary_key = None
            primary_key_changed = False
            
            if columns[self.table.key] is not None:
                new_primary_key = columns[self.table.key]
                if new_primary_key != old_primary_key:
                    # If new primary key already exists (and it's not the same record), reject update
                    if new_primary_key in self.table.key_to_rid:
                        existing_rid = self.table.key_to_rid[new_primary_key]
                        if existing_rid != base_rid:
                            # New key already exists for a different record - reject entire update
                            return False
                    # Otherwise, allow primary key update (for M2 compatibility)
                    primary_key_changed = True
            
            # Merge updates (cumulative approach)
            new_columns = []
            new_schema_encoding = 0
            
            for i, (old_val, new_val) in enumerate(zip(current_columns, columns)):
                if new_val is not None:
                    new_columns.append(new_val)
                    new_schema_encoding |= (1 << i)  # Mark column as updated
                else:
                    new_columns.append(old_val)
            
            # Generate new tail RID (with lock for thread safety)
            with self.table.tail_write_lock:
                new_tail_rid = self.table.next_tail_rid
                self.table.next_tail_rid += 1
            
            # Write tail record with cumulative data
            # Indirection in tail points to previous tail (or 0)
            prev_tail_rid = metadata['indirection']
            success = self.table._write_tail_record(
                new_tail_rid, 
                new_columns, 
                indirection=prev_tail_rid,
                schema_encoding=new_schema_encoding,
                base_rid=base_rid  # Track which base record this tail belongs to
            )
            
            if not success:
                return False
            
            # Update base record's indirection to point to new tail
            self.table._update_base_metadata(
                base_rid, 
                indirection=new_tail_rid,
                schema_encoding=metadata['schema_encoding'] | new_schema_encoding,
                timestamp=None
            )
            
            # Handle primary key update: update key_to_rid mapping and indices
            if primary_key_changed and new_primary_key is not None:
                # Remove old key from mapping
                if old_primary_key in self.table.key_to_rid:
                    del self.table.key_to_rid[old_primary_key]
                # Remove from primary key index
                self.table.index.delete_entry(self.table.key, old_primary_key, base_rid)
                
                # Add new key to mapping (if not already taken)
                if new_primary_key not in self.table.key_to_rid:
                    self.table.key_to_rid[new_primary_key] = base_rid
                    # Add to primary key index
                    self.table.index.insert_entry(self.table.key, new_primary_key, base_rid)
            
            # Log operation for rollback if in transaction
            if _transaction is not None:
                log_data = {
                    'rid': base_rid,
                    'old_indirection': prev_tail_rid,
                    'old_schema': metadata['schema_encoding'],
                    'new_tail_rid': new_tail_rid
                }
                if primary_key_changed and new_primary_key is not None:
                    log_data['old_primary_key'] = old_primary_key
                    log_data['new_primary_key'] = new_primary_key
                _transaction.log_operation('update', self.table, log_data)
            
            return True
            
        except Exception as e:
            # print(f"Update error: {e}")
            return False

    def sum(self, start_range, end_range, aggregate_column_index):
        """
        :param start_range: int         # Start of the key range to aggregate 
        :param end_range: int           # End of the key range to aggregate 
        :param aggregate_column_index: int  # Index of desired column to aggregate
        This function is only called on the primary key.
        Returns the summation of the given range upon success
        Returns False if no record exists in the given range
        """
        try:
            total = 0
            found_any = False
            
            # Iterate through the key range
            for key in range(start_range, end_range + 1):
                if key in self.table.key_to_rid:
                    # Use select to get the record
                    projection = [1] * self.table.num_columns
                    records = self.select(key, self.table.key, projection)
                    
                    if records and len(records) > 0:
                        record = records[0]
                        value = record.columns[aggregate_column_index]
                        if value is not None:
                            total += value
                            found_any = True
            
            if not found_any:
                return False
            
            return total
            
        except Exception as e:
            # print(f"Sum error: {e}")
            return False

    def sum_version(self, start_range, end_range, aggregate_column_index, relative_version):
        """
        :param start_range: int         # Start of the key range to aggregate 
        :param end_range: int           # End of the key range to aggregate 
        :param aggregate_column_index: int  # Index of desired column to aggregate
        :param relative_version: the relative version of the record you need to retrieve.
        This function is only called on the primary key.
        Returns the summation of the given range upon success
        Returns False if no record exists in the given range
        """
        try:
            total = 0
            found_any = False
            
            for key in range(start_range, end_range + 1):
                if key in self.table.key_to_rid:
                    projection = [1] * self.table.num_columns
                    records = self.select_version(key, self.table.key, projection, relative_version)
                    
                    if records and len(records) > 0:
                        record = records[0]
                        value = record.columns[aggregate_column_index]
                        if value is not None:
                            total += value
                            found_any = True
            
            if not found_any:
                return False
            
            return total
            
        except Exception as e:
            # print(f"Sum version error: {e}")
            return False

    def delete(self, primary_key, _transaction=None):
        """
        Delete a record with specified primary key
        Returns True upon successful deletion
        Return False if record doesn't exist or is locked due to 2PL
        """
        try:
            # Check if record exists
            if primary_key not in self.table.key_to_rid:
                return False
            
            rid = self.table.key_to_rid[primary_key]
            
            # Acquire exclusive lock if in transaction
            if _transaction is not None:
                if not _transaction.acquire_lock(rid, LockType.EXCLUSIVE):
                    return False  # Could not acquire lock
            
            # Check if already deleted
            if rid in self.table.deleted_rids:
                return False
            
            # Mark as deleted
            self.table.deleted_rids.add(rid)
            
            # Remove from key index
            del self.table.key_to_rid[primary_key]
            
            # Remove from column indices
            metadata, columns = self.table._read_record(rid)
            if metadata is not None:
                # Get current values (follow indirection if needed)
                if metadata['indirection'] != 0:
                    tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                    if tail_metadata is not None:
                        columns = tail_columns
                
                # Remove from indices
                for col_idx, value in enumerate(columns):
                    if self.table.index.indices[col_idx] is not None:
                        self.table.index.delete_entry(col_idx, value, rid)
                
                # Log operation for rollback if in transaction
                if _transaction is not None:
                    _transaction.log_operation('delete', self.table, {
                        'rid': rid,
                        'primary_key': primary_key,
                        'columns': list(columns) if columns else []
                    })
            
            return True
            
        except Exception as e:
            # print(f"Delete error: {e}")
            return False

    def increment(self, key, column):
        """
        Increments one column of the record
        This implementation should work if your select and update queries already work
        :param key: the primary key of the record to increment
        :param column: the column to increment
        Returns True if increment is successful
        Returns False if no record matches key or if target record is locked by 2PL.
        """
        r = self.select(key, self.table.key, [1] * self.table.num_columns)
        if r and len(r) > 0:
            updated_columns = [None] * self.table.num_columns
            updated_columns[column] = r[0].columns[column] + 1
            u = self.update(key, *updated_columns)
            return u
        return False
    
    # ========== EXTENDED QUERY FEATURES (BONUS) ==========
    
    def select_range(self, start_key, end_key, projected_columns_index):
        """
        Select all records with primary key in range [start_key, end_key] (inclusive).
        Returns list of Record objects.
        """
        try:
            records = []
            for key in range(start_key, end_key + 1):
                result = self.select(key, self.table.key, projected_columns_index)
                if result and len(result) > 0:
                    records.extend(result)
            return records
        except Exception as e:
            return []
    
    def select_where(self, conditions, projected_columns_index):
        """
        Select records matching multiple conditions.
        conditions: list of (column_index, operator, value) tuples
        operators: '==', '!=', '>', '<', '>=', '<='
        Returns list of Record objects.
        """
        try:
            # Get all base RIDs
            all_rids = set(self.table.key_to_rid.values())
            matching_rids = set()
            
            for col_idx, operator, value in conditions:
                col_rids = set()
                
                # Use index if available
                if col_idx < len(self.table.index.indices) and self.table.index.indices[col_idx] is not None:
                    if operator == '==':
                        col_rids = set(self.table.index.locate(col_idx, value))
                    elif operator == '!=':
                        # Get all RIDs and subtract matching ones
                        matching = set(self.table.index.locate(col_idx, value))
                        col_rids = all_rids - matching
                    elif operator in ['>', '>=', '<', '<=']:
                        # Range query using locate_range
                        if operator in ['>', '>=']:
                            begin = value if operator == '>=' else value + 1
                            end = float('inf')
                        else:
                            begin = -float('inf')
                            end = value if operator == '<=' else value - 1
                        col_rids = set(self.table.index.locate_range(begin, end, col_idx))
                else:
                    # Full table scan
                    for rid in all_rids:
                        if rid in self.table.deleted_rids:
                            continue
                        metadata, columns = self.table._read_record(rid)
                        if metadata and col_idx < len(columns):
                            # Get current value (may be in tail)
                            if metadata['indirection'] != 0:
                                tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                                if tail_metadata is not None:
                                    col_value = tail_columns[col_idx] if col_idx < len(tail_columns) else None
                                else:
                                    col_value = columns[col_idx] if col_idx < len(columns) else None
                            else:
                                col_value = columns[col_idx] if col_idx < len(columns) else None
                            
                            if col_value is not None and self._evaluate_condition(col_value, operator, value):
                                col_rids.add(rid)
                
                # Intersect with previous results
                if not matching_rids:
                    matching_rids = col_rids
                else:
                    matching_rids &= col_rids
            
            # Convert to records
            records = []
            for rid in matching_rids:
                if rid in self.table.deleted_rids:
                    continue
                metadata, columns = self.table._read_record(rid)
                if metadata:
                    # Get current value (may be in tail)
                    if metadata['indirection'] != 0:
                        tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                        if tail_metadata is not None:
                            current_columns = tail_columns
                        else:
                            current_columns = columns
                    else:
                        current_columns = columns
                    
                    projected = []
                    for i, include in enumerate(projected_columns_index):
                        if include == 1 and i < len(current_columns):
                            projected.append(current_columns[i])
                        else:
                            projected.append(None)
                    
                    primary_key = current_columns[self.table.key] if self.table.key < len(current_columns) else None
                    if primary_key is not None:
                        record = Record(rid, primary_key, projected)
                        records.append(record)
            
            return records
        except Exception as e:
            return []
    
    def _evaluate_condition(self, value, operator, target):
        """Evaluate a condition"""
        if operator == '==':
            return value == target
        elif operator == '!=':
            return value != target
        elif operator == '>':
            return value > target
        elif operator == '>=':
            return value >= target
        elif operator == '<':
            return value < target
        elif operator == '<=':
            return value <= target
        return False
    
    def avg(self, start_range, end_range, aggregate_column_index):
        """Calculate average of column values in range"""
        try:
            records = self.select_range(start_range, end_range, [1] * self.table.num_columns)
            if not records:
                return False
            
            total = 0
            count = 0
            for record in records:
                if aggregate_column_index < len(record.columns):
                    value = record.columns[aggregate_column_index]
                    if value is not None:
                        total += value
                        count += 1
            
            return total / count if count > 0 else False
        except Exception as e:
            return False
    
    def min(self, start_range, end_range, aggregate_column_index):
        """Find minimum value in range"""
        try:
            records = self.select_range(start_range, end_range, [1] * self.table.num_columns)
            if not records:
                return False
            
            min_val = None
            for record in records:
                if aggregate_column_index < len(record.columns):
                    value = record.columns[aggregate_column_index]
                    if value is not None:
                        if min_val is None or value < min_val:
                            min_val = value
            
            return min_val if min_val is not None else False
        except Exception as e:
            return False
    
    def max(self, start_range, end_range, aggregate_column_index):
        """Find maximum value in range"""
        try:
            records = self.select_range(start_range, end_range, [1] * self.table.num_columns)
            if not records:
                return False
            
            max_val = None
            for record in records:
                if aggregate_column_index < len(record.columns):
                    value = record.columns[aggregate_column_index]
                    if value is not None:
                        if max_val is None or value > max_val:
                            max_val = value
            
            return max_val if max_val is not None else False
        except Exception as e:
            return False
