package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config mirrors monitor/config.yaml. Field names follow the YAML keys.
type Config struct {
	ConfigVersion int    `yaml:"config_version"`
	DataRoot      string `yaml:"data_root"`

	Reth struct {
		RPCURL     string `yaml:"rpc_url"`
		P2PPort    int    `yaml:"p2p_port"`
		HeadPollMS int    `yaml:"head_poll_ms"`
	} `yaml:"reth"`

	P2P struct {
		ListenAddr      string `yaml:"listen_addr"`
		MaxPeers        int    `yaml:"max_peers"`
		MaxPendingPeers int    `yaml:"max_pending_peers"`
		EthVersions     []uint `yaml:"eth_versions"`
		DNSDiscovery    bool   `yaml:"dns_discovery"`
		StatusTimeoutS  int    `yaml:"status_timeout_s"`
		ServeHeadersMax int    `yaml:"serve_headers_max"`
	} `yaml:"p2p"`

	M1 struct {
		SampleRate                 float64   `yaml:"sample_rate"`
		AgesS                      []float64 `yaml:"ages_s"`
		TickMS                     int       `yaml:"tick_ms"`
		MaxHashesPerRequest        int       `yaml:"max_hashes_per_request"`
		MaxExpectedBytesPerRequest int       `yaml:"max_expected_bytes_per_request"`
		ReplyTimeoutS              int       `yaml:"reply_timeout_s"`
		StopEmptyRounds            int       `yaml:"stop_empty_rounds"`
		StopEmptyMinAgeS           float64   `yaml:"stop_empty_min_age_s"`
	} `yaml:"m1"`

	M2 struct {
		SubsampleFirstByteBelow int `yaml:"subsample_first_byte_below"`
		SessionWarmupS          int `yaml:"session_warmup_s"`
	} `yaml:"m2"`

	Body struct {
		RPCAfterMS         int `yaml:"rpc_after_ms"`
		PeerFetchAfterMS   int `yaml:"peer_fetch_after_ms"`
		PeerFetchMaxHashes int `yaml:"peer_fetch_max_hashes"`
	} `yaml:"body"`

	Limits struct {
		ResponseBytesErigon  int     `yaml:"response_bytes_erigon"`
		ResponseBytesDefault int     `yaml:"response_bytes_default"`
		TruncationMargin     float64 `yaml:"truncation_margin"`
	} `yaml:"limits"`

	Storage struct {
		FileWindowS      int `yaml:"file_window_s"`
		QueueRows        int `yaml:"queue_rows"`
		RetentionRawDays int `yaml:"retention_raw_days"`
		BudgetGiB        int `yaml:"budget_gib"`
		WarnFreeGiB      int `yaml:"warn_free_gib"`
	} `yaml:"storage"`

	HeartbeatS    int `yaml:"heartbeat_s"`
	LiveSnapshotS int `yaml:"live_snapshot_s"`
	TxStateTTLS   int `yaml:"tx_state_ttl_s"`
	TxSeenMemoryS int `yaml:"tx_seen_memory_s"`

	NTP struct {
		Server    string `yaml:"server"`
		IntervalS int    `yaml:"interval_s"`
	} `yaml:"ntp"`
}

// LoadConfig reads and validates the YAML file. It returns the parsed config,
// the raw bytes (archived per run) and their SHA-256.
func LoadConfig(path string) (*Config, []byte, string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, "", err
	}
	var c Config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return nil, nil, "", fmt.Errorf("parse %s: %w", path, err)
	}
	if err := c.validate(); err != nil {
		return nil, nil, "", err
	}
	sum := sha256.Sum256(raw)
	return &c, raw, hex.EncodeToString(sum[:]), nil
}

func (c *Config) validate() error {
	switch {
	case c.ConfigVersion < 1:
		return fmt.Errorf("config_version missing")
	case c.DataRoot == "":
		return fmt.Errorf("data_root missing")
	case len(c.M1.AgesS) == 0:
		return fmt.Errorf("m1.ages_s empty")
	case c.TxSeenMemoryS < c.TxStateTTLS:
		return fmt.Errorf("tx_seen_memory_s must be at least tx_state_ttl_s")
	case c.M1.SampleRate <= 0 || c.M1.SampleRate > 1:
		return fmt.Errorf("m1.sample_rate must be in (0, 1]")
	case c.P2P.ServeHeadersMax < 0 || c.P2P.ServeHeadersMax > 1024:
		return fmt.Errorf("p2p.serve_headers_max out of range")
	case c.M1.MaxHashesPerRequest > 256:
		return fmt.Errorf("m1.max_hashes_per_request > 256 exceeds Nethermind/Besu/Erigon serving limits")
	case c.M2.SubsampleFirstByteBelow < 0 || c.M2.SubsampleFirstByteBelow > 256:
		return fmt.Errorf("m2.subsample_first_byte_below out of range")
	case len(c.P2P.EthVersions) == 0:
		return fmt.Errorf("p2p.eth_versions empty")
	}
	if c.M1.AgesS[0] < 0 {
		return fmt.Errorf("m1.ages_s must not be negative")
	}
	for i := 1; i < len(c.M1.AgesS); i++ {
		if c.M1.AgesS[i] <= c.M1.AgesS[i-1] {
			return fmt.Errorf("m1.ages_s must be strictly increasing")
		}
	}
	for _, v := range c.P2P.EthVersions {
		if v != 68 && v != 69 {
			return fmt.Errorf("eth version %d not implemented (68, 69 only)", v)
		}
	}
	return nil
}
