package journal

import "hash/crc32"

func checksumForFuzz(p []byte) uint32 {
	return crc32.Checksum(p, crcTable)
}
