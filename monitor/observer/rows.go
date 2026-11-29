package main

// Row types of the raw streams. Hashes and node IDs are lowercase hex with 0x prefix
// (hashes) or without (node IDs). Nullable fields are pointers so that Parquet stores a real
// null instead of a zero that could be a valid value (nonce 0, fee 0).
// Fee fields are uint64 and saturate at MaxUint64 (real fees are far below); balances and
// values are decimal strings because they can exceed 2^64 wei.
// High-entropy strings use PLAIN encoding: parquet-go's default DELTA_LENGTH_BYTE_ARRAY compresses hex
// hashes to about 60 bytes per value, PLAIN plus zstd to about 33 (measured on mainnet data).

type TxRow struct {
	RunID         string  `parquet:"run_id,dict"`
	Hash          string  `parquet:"hash,plain"`
	FirstSeenNs   int64   `parquet:"first_seen_ns"`
	FirstSrc      string  `parquet:"first_src,dict"`  // ann | full | pooled | rpc | block
	FirstPeer     string  `parquet:"first_peer,dict"` // node id, empty for rpc/block
	BodySrc       string  `parquet:"body_src,dict"`   // full | pooled | rpc | fetch | none
	BodyNs        *int64  `parquet:"body_ns"`
	Type          *int32  `parquet:"type"`
	From          *string `parquet:"from,plain"`
	Nonce         *uint64 `parquet:"nonce"`
	GasLimit      *uint64 `parquet:"gas_limit"`
	FeeCap        *uint64 `parquet:"fee_cap"` // maxFeePerGas, or gasPrice for legacy/2930
	TipCap        *uint64 `parquet:"tip_cap"` // maxPriorityFeePerGas, or gasPrice
	BlobFeeCap    *uint64 `parquet:"blob_fee_cap"`
	NBlobs        *int32  `parquet:"n_blobs"`
	Size          *int32  `parquet:"size"` // consensus encoding size (no blob sidecar)
	Value         *string `parquet:"value,plain"`
	AcctNonce     *uint64 `parquet:"acct_nonce"`
	PoolNonce     *uint64 `parquet:"pool_nonce"` // our node's pending nonce for the sender
	AcctBalance   *string `parquet:"acct_balance,plain"`
	StateBlock    *uint64 `parquet:"state_block"`
	StateNs       *int64  `parquet:"state_ns"`
	Fresh         bool    `parquet:"fresh"` // first delivered by a session past its warm-up
	M2Sampled     bool    `parquet:"m2_sampled"`
	M1Sampled     bool    `parquet:"m1_sampled"`
	ClassAtSelect string  `parquet:"class_at_select,dict"` // E N F U R B once body and state were known, empty if never
	Stratum       string  `parquet:"stratum,dict"`         // E_low E_mid E_high for class E (tip tercile), else the class
	NPeers10s     int32   `parquet:"n_peers_10s"`          // distinct peers that announced/sent within 10 s (warm sessions)
	NPeers30s     int32   `parquet:"n_peers_30s"`
	NFull30s      int32   `parquet:"n_full_30s"`
}

type AnnRow struct {
	RunID          string `parquet:"run_id,dict"`
	Hash           string `parquet:"hash,dict"`
	Peer           string `parquet:"peer,dict"`
	TNs            int64  `parquet:"t_ns"`
	Kind           string `parquet:"kind,dict"` // ann | full
	AnnType        *int32 `parquet:"ann_type"`
	AnnSize        *int32 `parquet:"ann_size"`
	MsSinceSession int64  `parquet:"ms_since_session"`
	BeforeProbe    bool   `parquet:"before_probe"` // no probe of this tx sent to this peer yet
}

type ProbeRow struct {
	RunID      string  `parquet:"run_id,dict"`
	Hash       string  `parquet:"hash,dict"`
	AgeIdx     int32   `parquet:"age_idx"`
	AgeTargetS float32 `parquet:"age_target_s"`
	SentNs     int64   `parquet:"sent_ns"`
	Peer       string  `parquet:"peer,dict"`
	Result     string  `parquet:"result,dict"` // held | not_held | truncated | no_reply | disconnected
	RttMs      *int32  `parquet:"rtt_ms"`
	ReqID      uint64  `parquet:"req_id"`
	RespBytes  *int32  `parquet:"resp_bytes"`
	PeerHead   uint64  `parquet:"peer_head"` // peer's last reported head (eth/69 status/range update), 0 unknown
}

type ProbeRoundRow struct {
	RunID       string  `parquet:"run_id,dict"`
	Hash        string  `parquet:"hash,plain"`
	AgeIdx      int32   `parquet:"age_idx"`
	AgeTargetS  float32 `parquet:"age_target_s"`
	SentNs      int64   `parquet:"sent_ns"`
	NAsked      int32   `parquet:"n_asked"`
	HeadBlock   uint64  `parquet:"head_block"`
	NextBaseFee uint64  `parquet:"next_base_fee"`
	RethSubpool string  `parquet:"reth_subpool,dict"` // pending | queued | none | error | no_body
}

type BlockRow struct {
	RunID         string  `parquet:"run_id,dict"`
	Number        uint64  `parquet:"number"`
	Hash          string  `parquet:"hash,plain"`
	ParentHash    string  `parquet:"parent_hash,plain"`
	Timestamp     int64   `parquet:"timestamp"`
	BaseFee       uint64  `parquet:"base_fee"`
	GasUsed       uint64  `parquet:"gas_used"`
	GasLimit      uint64  `parquet:"gas_limit"`
	BlobGasUsed   *uint64 `parquet:"blob_gas_used"`
	ExcessBlobGas *uint64 `parquet:"excess_blob_gas"`
	NTxs          int32   `parquet:"n_txs"`
	RecvNs        int64   `parquet:"recv_ns"`
}

type BlockTxRow struct {
	RunID       string  `parquet:"run_id,dict"`
	BlockNumber uint64  `parquet:"block_number"`
	BlockHash   string  `parquet:"block_hash,dict"`
	Idx         int32   `parquet:"idx"`
	Hash        string  `parquet:"hash,plain"`
	From        string  `parquet:"from,plain"`
	Nonce       uint64  `parquet:"nonce"`
	Type        int32   `parquet:"type"`
	FeeCap      uint64  `parquet:"fee_cap"`
	TipCap      uint64  `parquet:"tip_cap"`
	BlobFeeCap  *uint64 `parquet:"blob_fee_cap"`
}

type SessionRow struct {
	RunID        string `parquet:"run_id,dict"`
	Event        string `parquet:"event,dict"` // connect | disconnect
	Peer         string `parquet:"peer,dict"`
	Ns           int64  `parquet:"ns"`
	ConnectNs    int64  `parquet:"connect_ns"`
	IP           string `parquet:"ip,dict"`          // pseudonym of the address (pseudonym.go), never the address itself
	ClientName   string `parquet:"client_name,dict"` // geth reth nethermind besu erigon other
	ClientRaw    string `parquet:"client_raw,dict"`
	Caps         string `parquet:"caps,dict"`
	EthVersion   int32  `parquet:"eth_version"`
	StatusHead   uint64 `parquet:"status_head"`
	StatusForkID string `parquet:"status_forkid,dict"`
	IsSelf       bool   `parquet:"is_self"`
	Reason       string `parquet:"reason,dict"`
	// disconnect rows only: eth messages per code over the session, JSON {"0x08": n}, and the codes
	// of the last message received and sent (-1 none); used to attribute remote disconnects
	MsgsRx string `parquet:"msgs_rx"`
	MsgsTx string `parquet:"msgs_tx"`
	LastRx int32  `parquet:"last_rx"`
	LastTx int32  `parquet:"last_tx"`
}

type HeartbeatRow struct {
	RunID           string `parquet:"run_id,dict"`
	Ns              int64  `parquet:"ns"`
	Peers           int32  `parquet:"peers"`
	PeersGeth       int32  `parquet:"peers_geth"`
	PeersReth       int32  `parquet:"peers_reth"`
	PeersNethermind int32  `parquet:"peers_nethermind"`
	PeersBesu       int32  `parquet:"peers_besu"`
	PeersErigon     int32  `parquet:"peers_erigon"`
	PeersOther      int32  `parquet:"peers_other"`
	SelfConnected   bool   `parquet:"self_connected"`
	HeadBlock       uint64 `parquet:"head_block"`
	HeadAgeMs       int64  `parquet:"head_age_ms"`
	// counters since the previous heartbeat
	TxNew          int64 `parquet:"tx_new"`
	TxFresh        int64 `parquet:"tx_fresh"`     // first seen from a peer past its warm-up: M1 candidates
	TxResighted    int64 `parquet:"tx_resighted"` // hashes seen again after their state expired
	TxBody         int64 `parquet:"tx_body"`
	TxClassified   int64 `parquet:"tx_classified"`
	Sampled        int64 `parquet:"sampled"`
	ProbeRounds    int64 `parquet:"probe_rounds"`
	ProbeReqs      int64 `parquet:"probe_reqs"`
	ProbeHeld      int64 `parquet:"probe_held"`
	ProbeNotHeld   int64 `parquet:"probe_not_held"`
	ProbeTrunc     int64 `parquet:"probe_truncated"`
	ProbeNoReply   int64 `parquet:"probe_no_reply"`
	ProbeDisc      int64 `parquet:"probe_disconnected"`
	FetchReqs      int64 `parquet:"fetch_reqs"`
	HeaderReqs     int64 `parquet:"header_reqs"`    // GetBlockHeaders received
	HeadersServed  int64 `parquet:"headers_served"` // headers returned in total
	SessionsOpened int64 `parquet:"sessions_opened"`
	SessionsClosed int64 `parquet:"sessions_closed"`
	HandshakeFail  int64 `parquet:"handshake_fail"`
	ForkIDReject   int64 `parquet:"forkid_reject"`
	// cumulative since run start
	DroppedRows  int64   `parquet:"dropped_rows"`
	EventDrops   int64   `parquet:"event_drops"`
	SampleScale  float64 `parquet:"sample_scale"` // < 1 when back pressure reduced sampling
	MaxQueueFill float64 `parquet:"max_queue_fill"`
	BytesWritten int64   `parquet:"bytes_written"`
	// clock
	ClockDriftNs  int64  `parquet:"clock_drift_ns"`
	KernOffsetNs  int64  `parquet:"kern_offset_ns"`
	KernEstErrUs  int64  `parquet:"kern_esterr_us"`
	KernMaxErrUs  int64  `parquet:"kern_maxerr_us"`
	KernUnsynced  bool   `parquet:"kern_unsynced"`
	NtpOffsetNs   *int64 `parquet:"ntp_offset_ns"` // latest SNTP measurement
	NtpRttNs      *int64 `parquet:"ntp_rtt_ns"`
	NtpAgeS       *int64 `parquet:"ntp_age_s"`
	HsFailReasons string `parquet:"hs_fail_reasons"` // JSON {reason: count} since last heartbeat
	DiskFreeBytes int64  `parquet:"disk_free_bytes"`
	DiskWarn      bool   `parquet:"disk_warn"`
}
