package main

import (
	"encoding/json"
	"fmt"
	"hash/crc32"
)

func encode(x any) []byte {
	b, err := json.Marshal(x)
	if err != nil {
		panic(err)
	}
	return b
}

func digest(q Queue) string { return fmt.Sprintf("%08x", crc32.ChecksumIEEE(encode(q))) }
