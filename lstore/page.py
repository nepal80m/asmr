import struct

class Page:
    """
    A page stores a fixed number of records for a single column.
    Uses list-based storage for simplicity and performance.
    Each value is a 64-bit integer (8 bytes).
    """

    def __init__(self):
        self.num_records = 0
        self.data = []  
        self.capacity = 512  

    def has_capacity(self):
        """Check if page has space for more records"""
        return self.num_records < self.capacity

    def write(self, value):
        """
        Write a value to the page and return its offset.
        Returns None if page is full.
        """
        if not self.has_capacity():
            return None
        
        # Ensure value is not None - should be 0 if no value provided
        if value is None:
            value = 0
        
        offset = self.num_records
        self.data.append(value)
        self.num_records += 1
        return offset
    
    def read(self, offset):
        """Read value at given offset"""
        if offset < 0 or offset >= self.num_records:
            return None
        return self.data[offset]
    
    def update(self, offset, value):
        """Update value at given offset"""
        if offset < 0 or offset >= self.num_records:
            return False
        self.data[offset] = value
        return True
    
    def serialize(self):
        """Serialize page to bytes for disk storage"""
        # Format: num_records (4 bytes) + data (8 bytes each)
        result = struct.pack('I', self.num_records)
        for value in self.data:
            # Use 'Q' (unsigned long long) to handle large RIDs (2^63)
            # Convert signed to unsigned if needed
            if value is None:
                # Should not happen, but handle gracefully
                value = 0
            elif value < 0:
                # For negative values, interpret as unsigned
                value = value & 0xFFFFFFFFFFFFFFFF
            result += struct.pack('Q', value)  # Q = unsigned long long (8 bytes)
        return result
    
    def deserialize(self, data):
        """Deserialize page from bytes"""
        if len(data) < 4:
            return False
        self.num_records = struct.unpack('I', data[:4])[0]
        self.data = []
        offset = 4
        for _ in range(self.num_records):
            if offset + 8 > len(data):
                return False
            value = struct.unpack('Q', data[offset:offset+8])[0]  # Q = unsigned long long
            # Convert back to signed if it was originally negative
            if value > 0x7FFFFFFFFFFFFFFF:
                value = value - 0x10000000000000000
            self.data.append(value)
            offset += 8
        return True
