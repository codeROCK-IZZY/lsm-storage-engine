package lsm

import "hash/fnv"

// A bloom filter per table answers "is this key possibly here?" without reading a data
// block. bitsPerKey 10 gives about a 1% false positive rate with k = 7 probes, derived from
// one 64-bit hash by double hashing (Kirsch and Mitzenmacher).

func keyHash(key []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(key)
	return h.Sum64()
}

func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	k := int(float64(bitsPerKey) * 0.69) // ln 2
	k = max(1, min(k, 30))
	nbits := max(64, len(hashes)*bitsPerKey)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	f := make([]byte, nbytes+1)
	f[nbytes] = byte(k)
	for _, h := range hashes {
		h1, h2 := uint32(h), uint32(h>>32)|1
		for i := 0; i < k; i++ {
			bit := (h1 + uint32(i)*h2) % uint32(nbits)
			f[bit/8] |= 1 << (bit % 8)
		}
	}
	return f
}

func bloomMayContain(f []byte, h uint64) bool {
	if len(f) < 2 {
		return true
	}
	nbytes := len(f) - 1
	nbits := uint32(nbytes * 8)
	k := int(f[nbytes])
	h1, h2 := uint32(h), uint32(h>>32)|1
	for i := 0; i < k; i++ {
		bit := (h1 + uint32(i)*h2) % nbits
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}
