// Command mainnet-forkids prints Ethereum mainnet's EIP-2124 fork identifiers as go-ethereum computes them
// (core/forkid), one per fork in activation order, as JSON. common/mainnet_forks.json is generated from it:
//
//	go run . > ../../common/mainnet_forks.json
//
// Regenerate after updating go-ethereum in go.mod, before every mainnet fork.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/params"
)

type entry struct {
	Hash        string `json:"hash"`
	Next        uint64 `json:"next"`
	ActivatedBy string `json:"activated_by"`
}

// forks mirrors forkid.gatherForks (unexported): block forks and time forks from the chain config.
func forks(cfg *params.ChainConfig, genesisTime uint64) ([]uint64, []uint64) {
	var byBlock, byTime []uint64
	kind := reflect.TypeFor[params.ChainConfig]()
	conf := reflect.ValueOf(cfg).Elem()
	for i := 0; i < kind.NumField(); i++ {
		f := kind.Field(i)
		if !strings.HasSuffix(f.Name, "Time") && !strings.HasSuffix(f.Name, "Block") {
			continue
		}
		if f.Type == reflect.TypeFor[*uint64]() {
			if v := conf.Field(i).Interface().(*uint64); v != nil && *v > genesisTime {
				byTime = append(byTime, *v)
			}
		}
		if f.Type == reflect.TypeFor[*big.Int]() {
			if v := conf.Field(i).Interface().(*big.Int); v != nil && v.Uint64() > 0 {
				byBlock = append(byBlock, v.Uint64())
			}
		}
	}
	slices.Sort(byBlock)
	slices.Sort(byTime)
	return slices.Compact(byBlock), slices.Compact(byTime)
}

func main() {
	cfg := params.MainnetChainConfig
	gen := core.DefaultGenesisBlock().ToBlock()
	blocks, times := forks(cfg, gen.Time())
	add := func(out []entry, id forkid.ID, by string) []entry {
		return append(out, entry{Hash: hex.EncodeToString(id.Hash[:]), Next: id.Next, ActivatedBy: by})
	}
	out := add(nil, forkid.NewID(cfg, gen, 0, gen.Time()), "genesis")
	for _, b := range blocks {
		out = add(out, forkid.NewID(cfg, gen, b, gen.Time()), fmt.Sprintf("block %d", b))
	}
	last := blocks[len(blocks)-1]
	for _, t := range times {
		out = add(out, forkid.NewID(cfg, gen, last, t), fmt.Sprintf("time %d", t))
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	enc.Encode(map[string]any{"source": "go-ethereum core/forkid, params.MainnetChainConfig", "forks": out})
}
