// Reference tool on the real goleveldb library (v1.0.0).
//   ldbref make <dir> <opens> <keys...>   make a database: each key is put in a session of its
//                                         own (value: a made-up text), then opened until the
//                                         MANIFEST number reaches <opens>
//   ldbref open <dir>                     open it as anycast does and print key names with the
//                                         length and a short hash of each value (never a value)
package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/syndtr/goleveldb/leveldb"
)

func manifestNum(dir string) int {
	b, _ := os.ReadFile(filepath.Join(dir, "CURRENT"))
	n, _ := strconv.Atoi(strings.TrimPrefix(strings.TrimSpace(string(b)), "MANIFEST-"))
	return n
}

func main() {
	switch os.Args[1] {
	case "make":
		dir := os.Args[2]
		target, _ := strconv.Atoi(os.Args[3])
		for _, kv := range os.Args[4:] {
			if strings.HasPrefix(kv, "@") { // open and close this many times
				n, _ := strconv.Atoi(kv[1:])
				for i := 0; i < n; i++ {
					db, err := leveldb.OpenFile(dir, nil)
					if err != nil {
						panic(err)
					}
					db.Close()
				}
				continue
			}
			parts := strings.SplitN(kv, "=", 2)
			db, err := leveldb.OpenFile(dir, nil)
			if err != nil {
				panic(err)
			}
			if err := db.Put([]byte(parts[0]), []byte(parts[1]), nil); err != nil {
				panic(err)
			}
			db.Close()
		}
		for manifestNum(dir) < target {
			db, err := leveldb.OpenFile(dir, nil)
			if err != nil {
				panic(err)
			}
			db.Close()
		}
	case "open":
		db, err := leveldb.OpenFile(os.Args[2], nil)
		if err != nil {
			fmt.Println("OPEN ERROR:", err)
			os.Exit(2)
		}
		it := db.NewIterator(nil, nil)
		for it.Next() {
			fmt.Printf("%s len=%d sha=%x\n", it.Key(), len(it.Value()), sha256.Sum256(it.Value()))
		}
		it.Release()
		db.Close()
	}
}
