"""
A data structure holding indices for various columns of a table. 
Key column should be indexed by default, other columns can be indexed through this object. 
Indices are usually B-Trees, but other data structures can be used as well.
"""

class Index:

    def __init__(self, table):
        
        self.indices = [None] * table.num_columns
        self.table = table
        
        
        self.create_index(table.key)

    def locate(self, column, value):
        """
        Returns the location (RID) of all records with the given value on column "column"
        Returns empty list if no records found or column not indexed.
        """
        if self.indices[column] is None:
            return []
        
        return self.indices[column].get(value, [])

    def locate_range(self, begin, end, column):
        """
        Returns the RIDs of all records with values in column "column" between "begin" and "end" (inclusive)
        """
        if self.indices[column] is None:
            return []
        
        rids = []
        for value, rid_list in self.indices[column].items():
            if begin <= value <= end:
                rids.extend(rid_list)
        
        return rids

    def create_index(self, column_number):
        """
        Create index on specific column.
        Index is a dictionary mapping: value -> [list of RIDs]
        Scans all existing records including tail lineage to build the index.
        """
        if column_number < 0 or column_number >= len(self.indices):
            return False
        
        self.indices[column_number] = {}
        
        # Scan all base records to build the index
        for base_rid in self.table.key_to_rid.values():
            if base_rid in self.table.deleted_rids:
                continue
            
            metadata, base_columns = self.table._read_record(base_rid)
            if metadata is None:
                continue
            
            # Get current value (may be in tail - cumulative approach)
            current_columns = base_columns
            if metadata['indirection'] != 0:
                tail_metadata, tail_columns = self.table._read_record(metadata['indirection'])
                if tail_metadata is not None:
                    current_columns = tail_columns
            
            # Add to index if column exists
            if column_number < len(current_columns):
                value = current_columns[column_number]
                if value not in self.indices[column_number]:
                    self.indices[column_number][value] = []
                if base_rid not in self.indices[column_number][value]:
                    self.indices[column_number][value].append(base_rid)
        
        return True

    def drop_index(self, column_number):
        """Drop index of specific column"""
        if column_number < 0 or column_number >= len(self.indices):
            return False
        
        self.indices[column_number] = None
        return True
    
    def insert_entry(self, column_number, value, rid):
        """
        Add a RID to the index for a given column value.
        Used internally by Table when inserting records.
        """
        if self.indices[column_number] is None:
            return
        
        if value not in self.indices[column_number]:
            self.indices[column_number][value] = []
        
        self.indices[column_number][value].append(rid)
    
    def delete_entry(self, column_number, value, rid):
        """
        Remove a RID from the index for a given column value.
        Used internally by Table when deleting records.
        """
        if self.indices[column_number] is None:
            return
        
        if value in self.indices[column_number]:
            if rid in self.indices[column_number][value]:
                self.indices[column_number][value].remove(rid)
            
            
            if not self.indices[column_number][value]:
                del self.indices[column_number][value]
