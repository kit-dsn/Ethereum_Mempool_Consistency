# Source references for the client behavior in Table II

Table II of the paper summarizes how the five client types store and forward transactions in their default
configuration. This file shows, for every cell, the code that determines it. Each reference links to the lines at the
release commit and quotes them; the quotes are copied from the source, not paraphrased.

| Client type | Release | Commit | Repository |
|---|---|---|---|
| Geth | v1.17.10 | `1df30b18d9ed35ee9d28ffd4648442c2204554ad` | https://github.com/ethereum/go-ethereum |
| reth | v2.8.1 | `d763342fa185e4e90ee79dc65f6a5706168b0bcb` | https://github.com/paradigmxyz/reth |
| Nethermind | 2.2.1 | `c4f1015be8b989dd609803cc50d3928d6e0dfd4f` | https://github.com/NethermindEth/nethermind |
| Besu | 26.10.1 | `e83703cdf863093b98ebe1d8719cd77cdf8639d8` | https://github.com/hyperledger/besu |
| Erigon | v3.8.0 | `7539da15473efd23e1d7d2660ad39782b3137e6f` | https://github.com/erigontech/erigon |

Paths are relative to the repository root of each client, except for Nethermind, whose code lies below
`src/Nethermind/`. Class names follow Section III-A of the paper: N (nonce gap), U (fee cap below the base fee),
F (insufficient funds).

## Contents

- [Mempool size (number of transactions) and mempool sections](#mempool-size-number-of-transactions-and-mempool-sections)
- [Stores class N transactions (nonce gap)](#stores-class-n-transactions-nonce-gap)
- [Stores class U transactions (fee cap below the base fee)](#stores-class-u-transactions-fee-cap-below-the-base-fee)
- [Stores class F transactions (insufficient funds)](#stores-class-f-transactions-insufficient-funds)
- [Per-sender limit (stored transactions)](#per-sender-limit-stored-transactions)
- [Forwards class N, U and F transactions](#forwards-class-n-u-and-f-transactions)
- [Connects to at most](#connects-to-at-most)
- [Pushes the full transaction to, and announces the hash to](#pushes-the-full-transaction-to-and-announces-the-hash-to)
- [Waits before requesting an announced transaction](#waits-before-requesting-an-announced-transaction)
- [Waits before announcing a received transaction](#waits-before-announcing-a-received-transaction)
- [Replacement must pay at least](#replacement-must-pay-at-least)
- [Terminates transaction gossip](#terminates-transaction-gossip)
- [Serving rules used by the monitor](#serving-rules-used-by-the-monitor)
- [Remarks](#remarks)

## Mempool size (number of transactions) and mempool sections

**Geth: 5120 (pending), 1024 (queued), 2.5 GiB (blob)**

The legacy pool keeps executable transactions in `pending` and all others in `queue`. `GlobalSlots` (4096 + 1024)
bounds the pending section and `GlobalQueue` the queued one. Blob transactions are kept in a separate pool whose disk
cap is 10 GiB / 4. The node starts with both default configurations.

[`core/txpool/legacypool/legacypool.go:157-171`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L157-L171)

```go
157  // DefaultConfig contains the default configurations for the transaction pool.
158  var DefaultConfig = Config{
159  	Journal:   "transactions.rlp",
160  	Rejournal: time.Hour,
161  
162  	PriceLimit: 1,
163  	PriceBump:  10,
164  
165  	AccountSlots: 16,
166  	GlobalSlots:  4096 + 1024, // urgent + floating queue capacity with 4:1 ratio
167  	AccountQueue: 64,
168  	GlobalQueue:  1024,
169  
170  	Lifetime: 3 * time.Hour,
171  }
```

[`core/txpool/blobpool/config.go:34-38`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/blobpool/config.go#L34-L38)

```go
34  // DefaultConfig contains the default configurations for the transaction pool.
35  var DefaultConfig = Config{
36  	Datadir:   "blobpool",
37  	Datacap:   10 * 1024 * 1024 * 1024 / 4, // TODO(karalabe): /4 handicap for rollout, gradually bump back up to 10GB
38  	PriceBump: 100,                         // either have patience or be aggressive, no mushy ground
```

[`eth/ethconfig/config.go:72-73`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/ethconfig/config.go#L72-L73)

```go
72  	TxPool:                  legacypool.DefaultConfig,
73  	BlobPool:                blobpool.DefaultConfig,
```

**reth: 10 000 and at most 20 MB each (pending, base fee, queued, blob)**

The pool has four sub-pools (pending, base fee, queued, blob). Each gets its own `SubPoolLimit`, whose default is
10 000 transactions or 20 MB, whichever is reached first.

[`crates/transaction-pool/src/config.rs:14-18`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L14-L18)

```rust
14  /// The default maximum allowed number of transactions in the given subpool.
15  pub const TXPOOL_SUBPOOL_MAX_TXS_DEFAULT: usize = 10_000;
16  
17  /// The default maximum allowed size of the given subpool.
18  pub const TXPOOL_SUBPOOL_MAX_SIZE_MB_DEFAULT: usize = 20;
```

[`crates/transaction-pool/src/config.rs:127-133`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L127-L133)

```rust
127  impl Default for PoolConfig {
128      fn default() -> Self {
129          Self {
130              pending_limit: Default::default(),
131              basefee_limit: Default::default(),
132              queued_limit: Default::default(),
133              blob_limit: Default::default(),
```

[`crates/transaction-pool/src/config.rs:192-199`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L192-L199)

```rust
192  impl Default for SubPoolLimit {
193      fn default() -> Self {
194          // either 10k transactions or 20MB
195          Self {
196              max_txs: TXPOOL_SUBPOOL_MAX_TXS_DEFAULT,
197              max_size: TXPOOL_SUBPOOL_MAX_SIZE_MB_DEFAULT * 1024 * 1024,
198          }
199      }
```

**Nethermind: 2048 (one section), 16 384 (blob)**

Nethermind keeps all non-blob transactions in one sorted collection of `Size` entries. Blob transactions go to a
persistent store with room for `PersistentBlobStorageSize` transactions.

[`src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs:14-17`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs#L14-L17)

```csharp
14      public int Size { get; set; } = 2048;
15      public BlobsSupportMode BlobsSupport { get; set; } = BlobsSupportMode.StorageWithReorgs;
16      public int SparseBlobProviderProbabilityPercent { get; set; } = 15;
17      public int PersistentBlobStorageSize { get; set; } = 16 * 1024; // theoretical max - 13GB (128KB * 6 * 16384); for one-blob txs - 2GB (128KB * 1 * 16384);
```

**Besu: 10 000 + 75 MB (pending and blob), 75 MB (queued)**

The default pool implementation is the layered pool. It chains a prioritized layer (at most 10 000 transactions, of
which at most 21 blob transactions), a ready layer and a sparse layer (75 MB each). The prioritized and the ready layer
hold transactions without nonce gap, which we count as pending; the sparse layer holds transactions behind a nonce gap,
which we count as queued.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java:100-106`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java#L100-L106)

```java
100    // 75 MB expressed in decimal bytes (75 * 10^6), not 75 MiB
101    long DEFAULT_PENDING_TRANSACTIONS_LAYER_MAX_CAPACITY_BYTES = 75L * 1_000_000L;
102    int DEFAULT_MAX_PRIORITIZED_TRANSACTIONS = 10000;
103    EnumMap<TransactionType, Integer> DEFAULT_MAX_PRIORITIZED_TRANSACTIONS_BY_TYPE =
104        new EnumMap<>(Map.of(TransactionType.BLOB, 21));
105    int DEFAULT_MAX_FUTURE_BY_SENDER = 200;
106    Implementation DEFAULT_TX_POOL_IMPLEMENTATION = Implementation.LAYERED;
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java:332-350`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java#L332-L350)

```java
332      final EndLayer endLayer = new EndLayer(metrics);
333  
334      final SparseTransactions sparseTransactions =
335          new SparseTransactions(
336              transactionPoolConfiguration,
337              ethScheduler,
338              endLayer,
339              metrics,
340              transactionReplacementTester,
341              blobCache);
342  
343      final ReadyTransactions readyTransactions =
344          new ReadyTransactions(
345              transactionPoolConfiguration,
346              ethScheduler,
347              sparseTransactions,
348              metrics,
349              transactionReplacementTester,
350              blobCache);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/AbstractPrioritizedTransactions.java:131-133`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/AbstractPrioritizedTransactions.java#L131-L133)

```java
131    protected int maxTransactionsNumber() {
132      return poolConfig.getMaxPrioritizedTransactions();
133    }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/ReadyTransactions.java:73-75`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/ReadyTransactions.java#L73-L75)

```java
73    protected long cacheFreeSpace() {
74      return poolConfig.getPendingTransactionsLayerMaxCapacityBytes() - getLayerSpaceUsed();
75    }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SparseTransactions.java:90-92`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SparseTransactions.java#L90-L92)

```java
90    protected long cacheFreeSpace() {
91      return poolConfig.getPendingTransactionsLayerMaxCapacityBytes() - getLayerSpaceUsed();
92    }
```

**Erigon: 10 000 (pending), 30 000 each (base fee, queued), at most 5400 blobs in total**

Erigon has three sub-pools with their own limits. Blob transactions are bounded by the total number of blobs in the
pool, not by a sub-pool of their own.

[`txnprovider/txpool/txpoolcfg/txpoolcfg.go:76-83`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/txpoolcfg/txpoolcfg.go#L76-L83)

```go
76  	PendingSubPoolLimit: 10_000,
77  	BaseFeeSubPoolLimit: 30_000,
78  	QueuedSubPoolLimit:  30_000,
79  
80  	MinFeeCap:          1,
81  	AccountSlots:       16,   // TODO: to choose right value (16 to be compatible with Geth)
82  	BlobSlots:          540,  // Default for a total of 30 txns for 18 blobs each - for hive tests
83  	TotalBlobPoolLimit: 5400, // Default for a total of 10 different accounts hitting the above limit
```

## Stores class N transactions (nonce gap)

A class N transaction has a predecessor that the node does not know. The question is whether the pool admits such a
transaction and in which section.

**Geth: yes (queued)**

A new transaction that does not replace a pending one is added to the queue. The queue promotes only the
transactions that `Ready` returns, that is, those whose nonce continues the pending nonce without gap.

[`core/txpool/legacypool/legacypool.go:784-788`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L784-L788)

```go
784  	// New transaction isn't replacing a pending one, push into queue
785  	replaced, err = pool.enqueueTx(hash, tx, true)
786  	if err != nil {
787  		return false, err
788  	}
```

[`core/txpool/legacypool/queue.go:190-192`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/queue.go#L190-L192)

```go
190  		// Gather all executable transactions and promote them
191  		readies := list.Ready(nonces.get(addr))
192  		promotable = append(promotable, readies...)
```

**reth: yes (queued)**

The sub-pool follows from state bits. A transaction behind a gap lacks `NO_NONCE_GAPS`, so its bits stay below
`BASE_FEE_POOL_BITS`, and the mapping puts it into the queued sub-pool.

[`crates/transaction-pool/src/pool/state.rs:17-20`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L17-L20)

```rust
17          /// Set to `1` if all ancestor transactions are pending.
18          const NO_PARKED_ANCESTORS = 0b10000000;
19          /// Set to `1` if the transaction is either the next transaction of the sender (on chain nonce == tx.nonce) or all prior transactions are also present in the pool.
20          const NO_NONCE_GAPS = 0b01000000;
```

[`crates/transaction-pool/src/pool/state.rs:41-45`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L41-L45)

```rust
41          const PENDING_POOL_BITS = Self::NO_PARKED_ANCESTORS.bits() | Self::NO_NONCE_GAPS.bits() | Self::ENOUGH_BALANCE.bits() | Self::NOT_TOO_MUCH_GAS.bits() |  Self::ENOUGH_FEE_CAP_BLOCK.bits() | Self::ENOUGH_BLOB_FEE_CAP_BLOCK.bits();
42  
43          const BASE_FEE_POOL_BITS = Self::NO_PARKED_ANCESTORS.bits() | Self::NO_NONCE_GAPS.bits() | Self::ENOUGH_BALANCE.bits() | Self::NOT_TOO_MUCH_GAS.bits();
44  
45          const QUEUED_POOL_BITS  = Self::NO_PARKED_ANCESTORS.bits();
```

[`crates/transaction-pool/src/pool/state.rs:192-204`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L192-L204)

```rust
192  impl From<TxState> for SubPool {
193      fn from(value: TxState) -> Self {
194          if value.is_pending() {
195              Self::Pending
196          } else if value.is_blob() {
197              // all _non-pending_ blob transactions are in the blob sub-pool
198              Self::Blob
199          } else if value.bits() < TxState::BASE_FEE_POOL_BITS.bits() {
200              Self::Queued
201          } else {
202              Self::BaseFee
203          }
204      }
```

**Nethermind: yes, if not full**

`GapNonceFilter` accepts a transaction behind a gap as long as the pool is not full. Once the pool is full, only
transactions that continue the sender's nonce sequence pass.

[`src/Nethermind/Nethermind.TxPool/Filters/GapNonceFilter.cs:21-33`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Filters/GapNonceFilter.cs#L21-L33)

```csharp
21          public AcceptTxResult Accept(Transaction tx, ref TxFilteringState state, TxHandlingOptions handlingOptions)
22          {
23              if (KeyedNonceManager.UsesKeyedNonce(tx))
24              {
25                  return AcceptTxResult.Accepted;
26              }
27  
28              bool isLocal = (handlingOptions & TxHandlingOptions.PersistentBroadcast) != 0;
29              bool nonceGapsAllowed = isLocal || !_txs.IsFull();
30              if (nonceGapsAllowed && !tx.CarriesBlobs)
31              {
32                  return AcceptTxResult.Accepted;
33              }
```

[`src/Nethermind/Nethermind.TxPool/Filters/GapNonceFilter.cs:37-43`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Filters/GapNonceFilter.cs#L37-L43)

```csharp
37              int numberOfSenderTxsInPending = tx.CarriesBlobs
38                  ? _blobTxs.GetAccountDomainBucketCount(tx.SenderAddress!)
39                  : _txs.GetAccountDomainBucketCount(tx.SenderAddress!); // since unknownSenderFilter will run before this one
40              ulong currentNonce = state.SenderAccount.Nonce;
41              ulong nextNonceInOrder = currentNonce + (ulong)numberOfSenderTxsInPending;
42              bool isTxNonceNextInOrder = tx.Nonce <= nextNonceInOrder;
43              if (!isTxNonceNextInOrder)
```

**Besu: yes (queued)**

Besu rejects only transactions that are `maxFutureBySender` (200) or more nonces ahead. Transactions behind a gap end
up in the sparse layer, which orders them by the size of the gap.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java:246-265`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java#L246-L265)

```java
246    private TransactionAddedResult nonceChecks(
247        final PendingTransaction pendingTransaction,
248        final long senderNonce,
249        final long nonceDistance) {
250      if (nonceDistance < 0) {
251        LOG.atTrace()
252            .setMessage("Drop already confirmed transaction {}, since current sender nonce is {}")
253            .addArgument(pendingTransaction::toTraceLog)
254            .addArgument(senderNonce)
255            .log();
256        return ALREADY_KNOWN;
257      } else if (nonceDistance >= poolConfig.getMaxFutureBySender()) {
258        LOG.atTrace()
259            .setMessage(
260                "Drop too much in the future transaction {}, since current sender nonce is {}")
261            .addArgument(pendingTransaction::toTraceLog)
262            .addArgument(senderNonce)
263            .log();
264        return NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
265      }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SparseTransactions.java:79-80`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SparseTransactions.java#L79-L80)

```java
79      orderByGap = new ArrayList<>(poolConfig.getMaxFutureBySender());
80      IntStream.range(0, poolConfig.getMaxFutureBySender())
```

**Erigon: yes (queued)**

As in reth, the sub-pool follows from marker bits. A gap clears `NoNonceGaps`, the marker falls below
`BaseFeePoolBits`, and `promote` moves the transaction to the queued sub-pool.

[`txnprovider/txpool/sub_pool.go:54-61`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/sub_pool.go#L54-L61)

```go
54  const (
55  	NoNonceGaps       SubPoolMarker = 0b010000
56  	EnoughBalance     SubPoolMarker = 0b001000
57  	NotTooMuchGas     SubPoolMarker = 0b000100
58  	EnoughFeeCapBlock SubPoolMarker = 0b000010
59  	IsLocal           SubPoolMarker = 0b000001
60  
61  	BaseFeePoolBits = NoNonceGaps + EnoughBalance + NotTooMuchGas
```

[`txnprovider/txpool/pool.go:2269-2276`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2269-L2276)

```go
2269  		// 2. Absence of nonce gaps. Set to 1 for transactions whose nonce is N, state nonce for
2270  		// the sender is M, and there are transactions for all nonces between M and N from the same
2271  		// sender. Set to 0 is the transaction's nonce is divided from the state nonce by one or more nonce gaps.
2272  		mt.subPool &^= NoNonceGaps
2273  		if noGapsNonce == mt.TxnSlot.Nonce {
2274  			mt.subPool |= NoNonceGaps
2275  			noGapsNonce++
2276  		}
```

[`txnprovider/txpool/pool.go:2328-2335`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2328-L2335)

```go
2328  	for worst := p.pending.Worst(); p.pending.Len() > 0 && (worst.subPool < BaseFeePoolBits || worst.minFeeCap.LtUint64(pendingBaseFee) || (worst.TxnSlot.TxType() == BlobTxnType && worst.TxnSlot.GetBlobFeeCap().LtUint64(pendingBlobFee))); worst = p.pending.Worst() {
2329  		tx := p.pending.PopWorst()
2330  		if worst.subPool >= BaseFeePoolBits {
2331  			p.baseFee.Add(tx, "demote-pending", logger)
2332  		} else {
2333  			p.queued.Add(tx, "demote-pending", logger)
2334  		}
2335  	}
```

## Stores class U transactions (fee cap below the base fee)

**Geth: yes (pending)**

Promotion from the queue to pending checks only the nonce, the balance and the gas limit, not the base fee. Admission
checks only that the tip reaches `PriceLimit` (1 wei by default). A transaction whose fee cap is below the base fee
therefore enters pending.

[`core/txpool/legacypool/queue.go:175-192`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/queue.go#L175-L192)

```go
175  		// Drop all transactions that are deemed too old (low nonce)
176  		forwards := list.Forward(currentState.GetNonce(addr))
177  		for _, tx := range forwards {
178  			dropped = append(dropped, tx.Hash())
179  		}
180  		log.Trace("Removing old queued transactions", "count", len(forwards))
181  
182  		// Drop all transactions that are too costly (low balance or out of gas)
183  		drops, _ := list.Filter(currentState.GetBalance(addr), gasLimit)
184  		for _, tx := range drops {
185  			dropped = append(dropped, tx.Hash())
186  		}
187  		log.Trace("Removing unpayable queued transactions", "count", len(drops))
188  		queuedNofundsMeter.Mark(int64(len(drops)))
189  
190  		// Gather all executable transactions and promote them
191  		readies := list.Ready(nonces.get(addr))
192  		promotable = append(promotable, readies...)
```

[`core/txpool/validation.go:160-161`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/validation.go#L160-L161)

```go
160  	if tx.GasTipCapIntCmp(opts.MinTip) < 0 {
161  		return fmt.Errorf("%w: gas tip cap %v, minimum needed %v", ErrTxGasPriceTooLow, tx.GasTipCap(), opts.MinTip)
```

[`core/txpool/legacypool/legacypool.go:162`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L162)

```go
162  	PriceLimit: 1,
```

**reth: yes (base fee)**

Such a transaction lacks only `ENOUGH_FEE_CAP_BLOCK`. Its bits still contain `BASE_FEE_POOL_BITS`, so it goes to the
base fee sub-pool.

[`crates/transaction-pool/src/pool/state.rs:28-31`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L28-L31)

```rust
28          /// Covers the Dynamic fee requirement.
29          ///
30          /// Set to 1 if `maxFeePerGas` of the transaction meets the requirement of the pending block.
31          const ENOUGH_FEE_CAP_BLOCK = 0b00001000;
```

[`crates/transaction-pool/src/pool/state.rs:41-43`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L41-L43)

```rust
41          const PENDING_POOL_BITS = Self::NO_PARKED_ANCESTORS.bits() | Self::NO_NONCE_GAPS.bits() | Self::ENOUGH_BALANCE.bits() | Self::NOT_TOO_MUCH_GAS.bits() |  Self::ENOUGH_FEE_CAP_BLOCK.bits() | Self::ENOUGH_BLOB_FEE_CAP_BLOCK.bits();
42  
43          const BASE_FEE_POOL_BITS = Self::NO_PARKED_ANCESTORS.bits() | Self::NO_NONCE_GAPS.bits() | Self::ENOUGH_BALANCE.bits() | Self::NOT_TOO_MUCH_GAS.bits();
```

[`crates/transaction-pool/src/pool/state.rs:192-204`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L192-L204)

```rust
192  impl From<TxState> for SubPool {
193      fn from(value: TxState) -> Self {
194          if value.is_pending() {
195              Self::Pending
196          } else if value.is_blob() {
197              // all _non-pending_ blob transactions are in the blob sub-pool
198              Self::Blob
199          } else if value.bits() < TxState::BASE_FEE_POOL_BITS.bits() {
200              Self::Queued
201          } else {
202              Self::BaseFee
203          }
204      }
```

**Nethermind: yes**

`FeeTooLowFilter` rejects a transaction only if its payable gas price is zero or the pool is full and the transaction
pays no more than the cheapest one. The payable gas price is `min(maxFeePerGas, baseFee + tip)`, which is the fee cap
itself when the fee cap is below the base fee, so it is not zero.

[`src/Nethermind/Nethermind.TxPool/Filters/FeeTooLowFilter.cs:31-52`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Filters/FeeTooLowFilter.cs#L31-L52)

```csharp
31              bool isEip1559Enabled = state.HeadSpec.IsEip1559Enabled;
32              UInt256 affordableGasPrice = tx.CalculateGasPrice(isEip1559Enabled, _headInfo.CurrentBaseFee);
33              // Don't accept zero fee txns even if pool is empty as will never run
34              if (isEip1559Enabled && !_thereIsPriorityContract && !tx.IsFree() && affordableGasPrice.IsZero)
35              {
36                  Metrics.PendingTransactionsTooLowFee++;
37                  if (_logger.IsTrace) _logger.Trace($"Skipped adding transaction {tx.ToString("  ")}, too low payable gas price with options {handlingOptions} from {new StackTrace()}");
38                  return AcceptTxResult.FeeTooLow;
39              }
40  
41              TxDistinctSortedPool relevantPool = (tx.CarriesBlobs ? _blobTxs : _txs);
42              if (relevantPool.IsFull() && relevantPool.TryGetLast(out Transaction? lastTx)
43                  && affordableGasPrice <= lastTx?.GasBottleneck)
44              {
45                  Metrics.PendingTransactionsTooLowFee++;
46                  if (_logger.IsTrace)
47                  {
48                      _logger.Trace($"Skipped adding transaction {tx.ToString("  ")}, too low payable gas price with options {handlingOptions} from {new StackTrace()}");
49                  }
50  
51                  return AcceptTxResult.FeeTooLow;
52              }
```

[`src/Nethermind/Nethermind.Core/TransactionExtensions.cs:49-52`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Core/TransactionExtensions.cs#L49-L52)

```csharp
49              public UInt256 CalculateEffectiveGasPrice(bool eip1559Enabled, in UInt256 baseFee) =>
50                  !eip1559Enabled ? tx.MaxPriorityFeePerGas
51                  : UInt256.AddOverflow(tx.MaxPriorityFeePerGas, baseFee, out UInt256 effectiveFee) ? tx.MaxFeePerGas
52                  : UInt256.Min(tx.MaxFeePerGas, effectiveFee);
```

**Besu: yes (pending)**

The pool validates with `TransactionValidationParams.transactionPool()`, whose third parameter `allowUnderpricedGas` is
`true`. The base fee check is skipped for these parameters. The prioritized layer takes only transactions that pay at
least the base fee, so the others stay in the ready layer.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:484-492`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L484-L492)

```java
484      final ValidationResult<TransactionInvalidReason> basicValidationResult =
485          getTransactionValidator()
486              .validate(
487                  transaction,
488                  chainHeadBlockHeader.getBaseFee(),
489                  Optional.of(
490                      Wei.ZERO), // TransactionValidationParams.transactionPool() allows underpriced
491                  // txs
492                  TransactionValidationParams.transactionPool());
```

[`ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/MainnetTransactionValidator.java:220-227`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/MainnetTransactionValidator.java#L220-L227)

```java
220        final Wei price = feeMarket.getTransactionPriceCalculator().price(transaction, maybeBaseFee);
221        if (!transactionValidationParams.allowUnderpricedGas()
222            && !transactionValidationParams.isAllowExceedingBalance()
223            && price.compareTo(maybeBaseFee.orElseThrow()) < 0) {
224          return ValidationResult.invalid(
225              TransactionInvalidReason.GAS_PRICE_BELOW_CURRENT_BASE_FEE,
226              "gasPrice is less than the current BaseFee");
227        }
```

[`ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/TransactionValidationParams.java:27-29`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/TransactionValidationParams.java#L27-L29)

```java
27    TransactionValidationParams transactionPoolParams =
28        ImmutableTransactionValidationParams.of(
29            true, false, true, true, true, false, false, false, true);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/BaseFeePrioritizedTransactions.java:169-175`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/BaseFeePrioritizedTransactions.java#L169-L175)

```java
169    protected boolean promotionFilter(final PendingTransaction pendingTransaction) {
170      // check if the tx is willing to pay at least the base fee
171      if (nextBlockBaseFee
172          .map(pendingTransaction.getTransaction().getMaxGasPrice()::lessThan)
173          .orElse(true)) {
174        return false;
175      }
```

**Erigon: yes (base fee)**

A transaction whose fee cap is below the base fee of the pending block lacks `EnoughFeeCapBlock`. `promote` keeps it
in, or demotes it to, the base fee sub-pool.

[`txnprovider/txpool/sub_pool.go:50-58`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/sub_pool.go#L50-L58)

```go
50  // 4. Dynamic fee requirement. Set to 1 if feeCap of the transaction is no less than baseFee of the currently pending block. Set to 0 otherwise.
51  // 5. Local transaction. Set to 1 if transaction is local.
52  type SubPoolMarker uint8
53  
54  const (
55  	NoNonceGaps       SubPoolMarker = 0b010000
56  	EnoughBalance     SubPoolMarker = 0b001000
57  	NotTooMuchGas     SubPoolMarker = 0b000100
58  	EnoughFeeCapBlock SubPoolMarker = 0b000010
```

[`txnprovider/txpool/pool.go:2328-2341`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2328-L2341)

```go
2328  	for worst := p.pending.Worst(); p.pending.Len() > 0 && (worst.subPool < BaseFeePoolBits || worst.minFeeCap.LtUint64(pendingBaseFee) || (worst.TxnSlot.TxType() == BlobTxnType && worst.TxnSlot.GetBlobFeeCap().LtUint64(pendingBlobFee))); worst = p.pending.Worst() {
2329  		tx := p.pending.PopWorst()
2330  		if worst.subPool >= BaseFeePoolBits {
2331  			p.baseFee.Add(tx, "demote-pending", logger)
2332  		} else {
2333  			p.queued.Add(tx, "demote-pending", logger)
2334  		}
2335  	}
2336  
2337  	// Promote best transactions from base fee pool to pending pool while they qualify
2338  	for best := p.baseFee.Best(); p.baseFee.Len() > 0 && best.subPool >= BaseFeePoolBits && best.minFeeCap.CmpUint64(pendingBaseFee) >= 0 && (best.TxnSlot.TxType() != BlobTxnType || best.TxnSlot.GetBlobFeeCap().CmpUint64(pendingBlobFee) >= 0); best = p.baseFee.Best() {
2339  		tx := p.baseFee.PopBest()
2340  		announceFirstPending(announcements, tx)
2341  		p.pending.Add(tx, logger)
```

## Stores class F transactions (insufficient funds)

Class F means that the balance does not cover the transaction together with the sender's preceding transactions.
"Partly" means that the client stores some of these transactions, depending on whether the balance covers the
transaction alone.

**Geth: no**

Admission requires that the balance covers the cost of the new transaction plus the cost of all pending transactions
of the sender (`ExistingExpenditure`).

[`core/txpool/validation.go:288-309`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/validation.go#L288-L309)

```go
288  	// Ensure the transactor has enough funds to cover the transaction costs
289  	var (
290  		balance = opts.State.GetBalance(from).ToBig()
291  		cost    = tx.Cost()
292  	)
293  	if balance.Cmp(cost) < 0 {
294  		return fmt.Errorf("%w: balance %v, tx cost %v, overshot %v", core.ErrInsufficientFunds, balance, cost, new(big.Int).Sub(cost, balance))
295  	}
296  	// Ensure the transactor has enough funds to cover for replacements or nonce
297  	// expansions without overdrafts
298  	spent := opts.ExistingExpenditure(from)
299  	if prev := opts.ExistingCost(from, tx.Nonce()); prev != nil {
300  		bump := new(big.Int).Sub(cost, prev)
301  		need := new(big.Int).Add(spent, bump)
302  		if balance.Cmp(need) < 0 {
303  			return fmt.Errorf("%w: balance %v, queued cost %v, tx bumped %v, overshot %v", core.ErrInsufficientFunds, balance, spent, bump, new(big.Int).Sub(need, balance))
304  		}
305  	} else {
306  		need := new(big.Int).Add(spent, cost)
307  		if balance.Cmp(need) < 0 {
308  			return fmt.Errorf("%w: balance %v, queued cost %v, tx cost %v, overshot %v", core.ErrInsufficientFunds, balance, spent, cost, new(big.Int).Sub(need, balance))
309  		}
```

[`core/txpool/legacypool/legacypool.go:572-577`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L572-L577)

```go
572  		ExistingExpenditure: func(addr common.Address) *big.Int {
573  			if list := pool.pending[addr]; list != nil {
574  				return list.totalcost.ToBig()
575  			}
576  			return new(big.Int)
577  		},
```

**reth: partly (queued)**

The validator rejects a transaction whose own cost exceeds the balance. When the transaction is inserted, the pool
adds up the cost of the sender's transactions in nonce order and clears `ENOUGH_BALANCE` once the sum exceeds the
balance. Without that bit the transaction lands in the queued sub-pool.

[`crates/transaction-pool/src/validate/eth.rs:788-803`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/validate/eth.rs#L788-L803)

```rust
788      /// Ensures the sender has sufficient account balance.
789      pub fn validate_sender_balance(
790          &self,
791          transaction: &Tx,
792          sender: &Account,
793      ) -> Result<(), InvalidPoolTransactionError> {
794          let cost = transaction.cost();
795  
796          if !self.disable_balance_check && cost > &sender.balance {
797              let expected = *cost;
798              return Err(InvalidTransactionError::InsufficientFunds(
799                  GotExpected { got: sender.balance, expected }.into(),
800              )
801              .into())
802          }
803          Ok(())
```

[`crates/transaction-pool/src/pool/txpool.rs:2254-2265`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/txpool.rs#L2254-L2265)

```rust
2254                  // set cumulative cost
2255                  tx.cumulative_cost = cumulative_cost;
2256  
2257                  // Update for next transaction
2258                  cumulative_cost = tx.next_cumulative_cost();
2259  
2260                  if cumulative_cost > on_chain_balance {
2261                      // sender lacks sufficient funds to pay for this transaction
2262                      tx.state.remove(TxState::ENOUGH_BALANCE);
2263                  } else {
2264                      tx.state.insert(TxState::ENOUGH_BALANCE);
2265                  }
```

[`crates/transaction-pool/src/pool/state.rs:21-25`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/state.rs#L21-L25)

```rust
21          /// Bit derived from the sender's balance.
22          ///
23          /// Set to `1` if the sender's balance can cover the maximum cost for this transaction (`feeCap * gasLimit + value`).
24          /// This includes cumulative costs of prior transactions, which ensures that the sender has enough funds for all max cost of prior transactions.
25          const ENOUGH_BALANCE = 0b00100000;
```

**Nethermind: no**

`BalanceTooLowFilter` sums the cost of the sender's transactions in the pool and of the new one and rejects the new
transaction if the balance does not cover the sum.

[`src/Nethermind/Nethermind.TxPool/Filters/BalanceTooLowFilter.cs:28-42`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Filters/BalanceTooLowFilter.cs#L28-L42)

```csharp
28              AccountStruct account = state.SenderAccount;
29              UInt256 balance = account.Balance;
30  
31              TxDistinctSortedPool pool = tx.CarriesBlobs ? _blobTxs : _txs;
32              bool overflow = tx.IsOverflowWhenSummingSenderBucket(pool, account.Nonce, unreservedOnly: false, state.HeadSpec.IsEip8250Enabled, out UInt256 cumulativeCost);
33              overflow |= tx.IsOverflowWhenAddingTxCostToCumulative(cumulativeCost, out cumulativeCost);
34  
35              if (overflow)
36              {
37                  if (_logger.IsTrace)
38                      _logger.Trace($"Skipped adding transaction {tx.ToString("  ")}, cost overflow.");
39                  return AcceptTxResult.Int256Overflow;
40              }
41  
42              if (balance < cumulativeCost)
```

**Besu: partly (pending)**

With the pool's validation parameters (`allowUnderpricedGas = true`), the balance is checked only against the value
of the transaction, not against its gas cost. A transaction moves into the prioritized layer only if the balance covers
its upfront cost after the preceding transactions of the sender; otherwise it remains in the ready layer.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:540-545`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L540-L545)

```java
540        final Account senderAccount = worldState.get(transaction.getSender());
541        return new ValidationResultAndAccount(
542            senderAccount,
543            getTransactionValidator()
544                .validateForSender(
545                    transaction, senderAccount, TransactionValidationParams.transactionPool()));
```

[`ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/MainnetTransactionValidator.java:308-336`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/core/src/main/java/org/hyperledger/besu/ethereum/mainnet/MainnetTransactionValidator.java#L308-L336)

```java
308      // check if the sender has enough balance to pay for the gas
309      final Wei maxUpfrontGasCost =
310          transaction.getMaxUpfrontGasCost(gasCalculator.blobGasCost(transaction.getBlobCount()));
311      if (!validationParams.allowUnderpricedGas() && maxUpfrontGasCost.compareTo(senderBalance) > 0) {
312        return ValidationResult.invalid(
313            TransactionInvalidReason.UPFRONT_GAS_COST_EXCEEDS_BALANCE,
314            String.format(
315                "transaction up-front gas cost %s exceeds transaction sender account balance %s for sender %s",
316                maxUpfrontGasCost.toQuantityHexString(),
317                senderBalance.toQuantityHexString(),
318                transaction.getSender()));
319      }
320  
321      // then check if the sender has enough balance to pay to the value transfer if present
322      if (!transaction.getValue().isZero()) {
323        final Wei actualCompareBalance =
324            validationParams.allowUnderpricedGas()
325                ? senderBalance // ignore gas cost when underpriced gas is allowed
326                : senderBalance.subtract(maxUpfrontGasCost);
327        if (transaction.getValue().compareTo(actualCompareBalance) > 0) {
328          return ValidationResult.invalid(
329              TransactionInvalidReason.INSUFFICIENT_FUNDS_FOR_TRANSFER,
330              String.format(
331                  "transfer value %s exceeds transaction sender account balance %s for sender %s",
332                  transaction.getValue().toQuantityHexString(),
333                  senderBalance.toQuantityHexString(),
334                  transaction.getSender()));
335        }
336      }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/BaseFeePrioritizedTransactions.java:198-199`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/BaseFeePrioritizedTransactions.java#L198-L199)

```java
198      // check is the sender has enough balance
199      return senderBalanceChecker.hasEnoughBalanceFor(pendingTransaction);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SenderBalanceChecker.java:101-124`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/SenderBalanceChecker.java#L101-L124)

```java
101      public boolean hasEnoughBalanceFor(final PendingTransaction pendingTransaction) {
102        final var tx = pendingTransaction.getTransaction();
103        final var sender = tx.getSender();
104  
105        final var senderBalance = senderBalancesCache.computeIfAbsent(sender, this::getSenderBalance);
106  
107        final var gasCalculator =
108            protocolSchedule.getByBlockHeader(blockchain.getChainHeadHeader()).getGasCalculator();
109        final var upfrontCost = tx.getUpfrontCost(gasCalculator.blobGasCost(tx.getBlobCount()));
110  
111        if (senderBalance.lessThan(upfrontCost)) {
112          LOG.atTrace()
113              .setMessage("Sender balance {} is not enough to pay upfront cost {} for transaction {}")
114              .addArgument(senderBalance::toHumanReadableString)
115              .addArgument(upfrontCost::toHumanReadableString)
116              .addArgument(pendingTransaction::toTraceLog)
117              .log();
118  
119          senderBalancesCache.put(sender, Wei.ZERO);
120          return false;
121        }
122  
123        senderBalancesCache.put(sender, senderBalance.subtract(upfrontCost));
124        return true;
```

**Erigon: partly (queued)**

`validateTx` rejects a transaction whose own required balance (gas times fee cap, blob gas, value) exceeds the
balance. The cumulative check clears `EnoughBalance` for transactions that the balance does not cover together with
their predecessors; those are kept in the queued sub-pool.

[`txnprovider/txpool/pool.go:1113-1120`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L1113-L1120)

```go
1113  	// Transactor should have enough funds to cover the costs
1114  	total := requiredBalance(txn)
1115  	if senderBalance.Cmp(total) < 0 {
1116  		if txn.Traced {
1117  			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx insufficient funds idHash=%x balance in state=%d, txn.gas*txn.tip=%d", txn.IDHash, senderBalance, total))
1118  		}
1119  		return txpoolcfg.InsufficientFunds, nil
1120  	}
```

[`txnprovider/txpool/pool.go:1215-1218`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L1215-L1218)

```go
1215  func requiredBalance(txn *TxnSlot) *uint256.Int {
1216  	// See https://github.com/ethereum/EIPs/pull/3594
1217  	total := uint256.NewInt(txn.GetGas())
1218  	_, overflow := total.MulOverflow(total, txn.GetFeeCap())
```

[`txnprovider/txpool/pool.go:1237-1241`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L1237-L1241)

```go
1237  	_, overflow = total.AddOverflow(total, txn.GetValue())
1238  	if overflow {
1239  		return maxUint256
1240  	}
1241  	return total
```

[`txnprovider/txpool/pool.go:2278-2293`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2278-L2293)

```go
2278  		// 3. Sufficient balance for gas. Set to 1 if the balance of sender's account in the
2279  		// state is B, nonce of the sender in the state is M, nonce of the transaction is N, and the
2280  		// sum of feeCap x gasLimit + transferred_value of all transactions from this sender with
2281  		// nonces N+1 ... M is no more than B. Set to 0 otherwise. In other words, this bit is
2282  		// set if there is currently a guarantee that the transaction and all its required prior
2283  		// transactions will be able to pay for gas.
2284  		mt.subPool &^= EnoughBalance
2285  		mt.cumulativeBalanceDistance = math.MaxUint64
2286  		if mt.TxnSlot.Nonce >= senderNonce {
2287  			cumulativeRequiredBalance = cumulativeRequiredBalance.Add(cumulativeRequiredBalance, needBalance) // already deleted all transactions with nonce <= sender.nonce
2288  			if senderBalance.Gt(cumulativeRequiredBalance) || senderBalance.Eq(cumulativeRequiredBalance) {
2289  				mt.subPool |= EnoughBalance
2290  			} else if cumulativeRequiredBalance.IsUint64() && senderBalance.IsUint64() {
2291  				mt.cumulativeBalanceDistance = cumulativeRequiredBalance.Uint64() - senderBalance.Uint64()
2292  			}
2293  		}
```

## Per-sender limit (stored transactions)

**Geth: 16**

`AccountSlots` is 16 and `AccountQueue` 64. Pending transactions above 16 per sender are only removed when the
pending section exceeds `GlobalSlots`; the queue caps each sender at 64 transactions whenever it promotes.

[`core/txpool/legacypool/legacypool.go:165-168`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L165-L168)

```go
165  	AccountSlots: 16,
166  	GlobalSlots:  4096 + 1024, // urgent + floating queue capacity with 4:1 ratio
167  	AccountQueue: 64,
168  	GlobalQueue:  1024,
```

[`core/txpool/legacypool/legacypool.go:1436-1445`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L1436-L1445)

```go
1436  	for addr, list := range pool.pending {
1437  		// Only evict transactions from high rollers
1438  		length := uint64(list.Len())
1439  		pending += length
1440  		if length > pool.config.AccountSlots {
1441  			spammers.Push(addr, length)
1442  		}
1443  	}
1444  	if pending <= pool.config.GlobalSlots {
1445  		return
```

[`core/txpool/legacypool/queue.go:196-202`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/queue.go#L196-L202)

```go
196  		// Drop all transactions over the allowed limit
197  		var caps = list.Cap(int(q.config.AccountQueue))
198  		for _, tx := range caps {
199  			hash := tx.Hash()
200  			dropped = append(dropped, hash)
201  			log.Trace("Removing cap-exceeding queued transaction", "hash", hash)
202  		}
```

**reth: 16**

A remote transaction is rejected when the sender already has `max_account_slots` (16) transactions in the pool, in
any sub-pool. A transaction at the sender's on-chain nonce always passes.

[`crates/transaction-pool/src/config.rs:11-12`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L11-L12)

```rust
11  /// Guarantees max transactions for one sender, compatible with geth/erigon
12  pub const TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER: usize = 16;
```

[`crates/transaction-pool/src/config.rs:135`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L135)

```rust
135              max_account_slots: TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER,
```

[`crates/transaction-pool/src/pool/txpool.rs:1994-2004`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/txpool.rs#L1994-L2004)

```rust
1994          if !self.local_transactions_config.is_local(transaction.origin, transaction.sender_ref()) {
1995              let current_txs =
1996                  self.tx_counter.get(&transaction.sender_id()).copied().unwrap_or_default();
1997  
1998              // Reject transactions if sender's capacity is exceeded.
1999              // If transaction's nonce matches on-chain nonce always let it through
2000              if current_txs >= self.max_account_slots && transaction.nonce() > on_chain_nonce {
2001                  return Err(InsertErr::ExceededSenderTransactionsCapacity {
2002                      transaction: Arc::new(transaction),
2003                  })
2004              }
```

**Nethermind: none**

`MaxPendingTxsPerSender` is 0, which `FutureNonceFilter` treats as no limit.

[`src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs:22`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs#L22)

```csharp
22      public int MaxPendingTxsPerSender { get; set; } = 0;
```

[`src/Nethermind/Nethermind.TxPool/Filters/FutureNonceFilter.cs:23-31`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Filters/FutureNonceFilter.cs#L23-L31)

```csharp
23          int relevantMaxPendingTxsPerSender = (tx.CarriesBlobs
24              ? _txPoolConfig.MaxPendingBlobTxsPerSender
25              : _txPoolConfig.MaxPendingTxsPerSender);
26  
27          // MaxPendingTxsPerSender/MaxPendingBlobTxsPerSender equal 0 means no limit
28          if (relevantMaxPendingTxsPerSender == 0)
29          {
30              return AcceptTxResult.Accepted;
31          }
```

**Besu: nonce gap at most 200**

The layered pool limits how far a nonce may lie ahead of the sender's nonce (`maxFutureBySender`), not the number of
transactions.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java:105`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java#L105)

```java
105    int DEFAULT_MAX_FUTURE_BY_SENDER = 200;
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java:257-264`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java#L257-L264)

```java
257      } else if (nonceDistance >= poolConfig.getMaxFutureBySender()) {
258        LOG.atTrace()
259            .setMessage(
260                "Drop too much in the future transaction {}, since current sender nonce is {}")
261            .addArgument(pendingTransaction::toTraceLog)
262            .addArgument(senderNonce)
263            .log();
264        return NONCE_TOO_FAR_IN_FUTURE_FOR_SENDER;
```

**Erigon: 16, nonce gap at most 64**

A remote transaction is rejected as spam when the sender has more than `AccountSlots` (16) transactions in the pool.
Queued transactions more than `MaxNonceGap` (64) nonces ahead are evicted.

[`txnprovider/txpool/txpoolcfg/txpoolcfg.go:81`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/txpoolcfg/txpoolcfg.go#L81)

```go
81  	AccountSlots:       16,   // TODO: to choose right value (16 to be compatible with Geth)
```

[`txnprovider/txpool/txpoolcfg/txpoolcfg.go:87`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/txpoolcfg/txpoolcfg.go#L87)

```go
87  	MaxNonceGap: 64, // Evict queued txns with a nonce gap > 64 from the on-chain nonce
```

[`txnprovider/txpool/pool.go:1094-1099`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L1094-L1099)

```go
1094  	if !isLocal && uint64(p.all.count(txn.SenderID)) > p.cfg.AccountSlots {
1095  		if txn.Traced {
1096  			p.logger.Info(fmt.Sprintf("TX TRACING: validateTx marked as spamming idHash=%x slots=%d, limit=%d", txn.IDHash, p.all.count(txn.SenderID), p.cfg.AccountSlots))
1097  		}
1098  		return txpoolcfg.Spammer, nil
1099  	}
```

[`txnprovider/txpool/pool.go:2229-2236`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2229-L2236)

```go
2229  		case p.cfg.MaxNonceGap > 0 && mt.TxnSlot.Nonce > noGapsNonce && mt.TxnSlot.Nonce-noGapsNonce > p.cfg.MaxNonceGap:
2230  			// Evict "zombie" queued transactions whose nonce is so far ahead of the sender's
2231  			// on-chain nonce (accounting for any consecutive txns already in the pool) that they
2232  			// can practically never become pending. This prevents unbounded pool bloat from accounts
2233  			// that submitted transactions with impossibly large nonce gaps (e.g. nonce 144968 when
2234  			// on-chain nonce is 6398). The gap threshold is configurable via MaxNonceGap (default 64).
2235  			deleteAndContinueReasonLog = "nonce gap too large"
2236  			discardReason = txpoolcfg.NonceTooDistant
```

## Forwards class N, U and F transactions

These three rows of Table II follow from one rule per client type: which transactions the client hands to its
broadcaster.

**Geth: N no, U yes, F no**

Broadcasting starts from the `NewTxsEvent` that the pool sends for transactions that were promoted to (or replaced in)
pending. Class U transactions are pending in Geth and are forwarded; class N transactions stay queued and class F
transactions are not stored.

[`core/txpool/legacypool/legacypool.go:1288-1294`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L1288-L1294)

```go
1288  	if len(events) > 0 {
1289  		var txs []*types.Transaction
1290  		for _, set := range events {
1291  			txs = append(txs, set.Flatten()...)
1292  		}
1293  		pool.txFeed.Send(core.NewTxsEvent{Txs: txs})
1294  	}
```

[`eth/handler.go:508`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L508)

```go
508  	h.txsSub = h.txpool.SubscribeTransactions(h.txsCh, false)
```

[`eth/handler.go:609-620`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L609-L620)

```go
609  // txBroadcastLoop announces new transactions to connected peers.
610  func (h *handler) txBroadcastLoop() {
611  	defer h.wg.Done()
612  	for {
613  		select {
614  		case event := <-h.txsCh:
615  			h.BroadcastTransactions(event.Txs)
616  		case <-h.txsSub.Err():
617  			return
618  		}
619  	}
620  }
```

**reth: N no, U no, F no**

The network manager listens only for new pending transactions. Class N and F transactions sit in the queued sub-pool,
class U transactions in the base fee sub-pool, so none of them is propagated when it arrives.

[`crates/net/network/src/transactions/mod.rs:430-432`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L430-L432)

```rust
430          // install a listener for new __pending__ transactions that are allowed to be propagated
431          // over the network
432          let pending = pool.pending_transactions_listener();
```

[`crates/net/network/src/transactions/mod.rs:822-833`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L822-L833)

```rust
822      fn on_new_pending_transactions(&mut self, hashes: Vec<TxHash>) {
823          // We intentionally do not gate this on initial sync.
824          // During initial sync we skip importing tx announcements from peers in
825          // `on_new_pooled_transaction_hashes`, so transactions reaching this path are local.
826          if self.network.tx_gossip_disabled() {
827              return
828          }
829  
830          trace!(target: "net::tx", num_hashes=?hashes.len(), "Start propagating transactions");
831  
832          self.propagate_all(hashes);
833      }
```

**Nethermind: N yes, U yes, F no**

Every transaction that passes the filters is handed to the broadcaster, whatever its nonce or fee. Class F
transactions do not pass `BalanceTooLowFilter`.

[`src/Nethermind/Nethermind.TxPool/TxPool.cs:2033-2035`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPool.cs#L2033-L2035)

```csharp
2033  
2034                  _broadcaster.Broadcast(tx, isPersistentBroadcast);
2035  
```

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:112-122`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L112-L122)

```csharp
112          public bool Broadcast(Transaction tx, bool isPersistent)
113          {
114              if (isPersistent)
115              {
116                  return StartBroadcast(tx);
117              }
118  
119              BroadcastOnce(tx);
120  
121              return true;
122          }
```

**Besu: N yes, U yes, F partly**

Every transaction added to the pool, in any layer, is passed to the broadcaster. Class F transactions are forwarded
when Besu stores them (see the class F row).

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:237-238`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L237-L238)

```java
237      if (!addedTransactions.isEmpty()) {
238        transactionBroadcaster.onTransactionsAdded(addedTransactions);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java:93-95`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java#L93-L95)

```java
93    @Override
94    public void onTransactionsAdded(final Collection<Transaction> transactions) {
95      final int currPeerCount = ethContext.getEthPeers().peerCount();
```

**Erigon: N no, U no, F no**

Erigon announces a transaction when it enters the pending sub-pool for the first time. Transactions that stay in the
base fee or queued sub-pool are never queued for propagation.

[`txnprovider/txpool/pool.go:2316-2322`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2316-L2322)

```go
2316  func announceFirstPending(announcements *Announcements, mt *metaTxn) {
2317  	if mt.announced {
2318  		return
2319  	}
2320  	mt.announced = true
2321  	announcements.Append(mt.TxnSlot.TxType(), mt.TxnSlot.Size, mt.TxnSlot.IDHash[:])
2322  }
```

[`txnprovider/txpool/pool.go:2337-2341`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2337-L2341)

```go
2337  	// Promote best transactions from base fee pool to pending pool while they qualify
2338  	for best := p.baseFee.Best(); p.baseFee.Len() > 0 && best.subPool >= BaseFeePoolBits && best.minFeeCap.CmpUint64(pendingBaseFee) >= 0 && (best.TxnSlot.TxType() != BlobTxnType || best.TxnSlot.GetBlobFeeCap().CmpUint64(pendingBlobFee) >= 0); best = p.baseFee.Best() {
2339  		tx := p.baseFee.PopBest()
2340  		announceFirstPending(announcements, tx)
2341  		p.pending.Add(tx, logger)
```

[`txnprovider/txpool/pool.go:2567-2570`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2567-L2570)

```go
2567  				// broadcast remote transactions
2568  				const remoteTxnsBroadcastMaxPeers uint64 = 3
2569  				p.p2pSender.BroadcastPooledTxns(remoteTxnRlps, remoteTxnsBroadcastMaxPeers)
2570  				p.p2pSender.AnnouncePooledTxns(remoteTxnTypes, remoteTxnSizes, remoteTxnHashes, remoteTxnsBroadcastMaxPeers*2)
```

## Connects to at most

**Geth: 50 nodes**

[`node/defaults.go:72-74`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/node/defaults.go#L72-L74)

```go
72  	P2P: p2p.Config{
73  		ListenAddr:  ":30303",
74  		MaxPeers:    50,
```

**reth: 100 outgoing + 30 incoming nodes**

[`crates/net/network-types/src/peers/config.rs:10-14`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network-types/src/peers/config.rs#L10-L14)

```rust
10  /// Maximum number of available slots for outbound sessions.
11  pub const DEFAULT_MAX_COUNT_PEERS_OUTBOUND: u32 = 100;
12  
13  /// Maximum number of available slots for inbound sessions.
14  pub const DEFAULT_MAX_COUNT_PEERS_INBOUND: u32 = 30;
```

**Nethermind: 50 nodes**

[`src/Nethermind/Nethermind.Network/Config/NetworkConfig.cs:32`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/Config/NetworkConfig.cs#L32)

```csharp
32          public int MaxActivePeers { get; set; } = 50;
```

**Besu: 25 nodes**

[`app/src/main/java/org/hyperledger/besu/cli/DefaultCommandValues.java:95-96`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/app/src/main/java/org/hyperledger/besu/cli/DefaultCommandValues.java#L95-L96)

```java
95    /** The constant DEFAULT_MAX_PEERS. */
96    int DEFAULT_MAX_PEERS = 25;
```

**Erigon: 64 nodes**

[`node/nodecfg/defaults.go:49-52`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/node/nodecfg/defaults.go#L49-L52)

```go
49  	P2P: p2p.Config{
50  		ListenAddr:      ":30303",
51  		ProtocolVersion: []uint{direct.ETH69, direct.ETH70, direct.ETH71},
52  		MaxPeers:        64,
```

## Pushes the full transaction to, and announces the hash to

Here n is the number of connected nodes. A push sends the whole transaction in a `Transactions` message, an
announcement only its hash in `NewPooledTransactionHashes`.

**Geth: push to ceil(sqrt(n)), announce to all other nodes**

For each transaction, `choosePeers` sorts the connected nodes by a keyed hash of our node ID, the node's ID and the
sender address and takes the first `ceil(sqrt(n))`. These get the transaction, all other nodes that do not know it
get the hash. Blob transactions and transactions larger than `txMaxBroadcastSize` are only announced.

[`eth/handler.go:569-594`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L569-L594)

```go
569  	for _, tx := range txs {
570  		var directSet map[*ethPeer]struct{}
571  		switch {
572  		case tx.Type() == types.BlobTxType:
573  			blobTxs++
574  		case tx.Size() > txMaxBroadcastSize:
575  			largeTxs++
576  		default:
577  			// Get transaction sender address. Here we can ignore any error
578  			// since we're just interested in any value.
579  			txSender, _ := types.Sender(signer, tx)
580  			directSet = choice.choosePeers(peers, txSender)
581  		}
582  
583  		for _, peer := range peers {
584  			if peer.KnownTransaction(tx.Hash()) {
585  				continue
586  			}
587  			if _, ok := directSet[peer]; ok {
588  				// Send direct.
589  				txset[peer] = append(txset[peer], tx.Hash())
590  			} else {
591  				// Send announcement.
592  				annos[peer] = append(annos[peer], tx.Hash())
593  			}
594  		}
```

[`eth/handler.go:783-806`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L783-L806)

```go
783  func (bc *broadcastChoice) choosePeers(peers []*ethPeer, txSender common.Address) map[*ethPeer]struct{} {
784  	// Compute randomized scores.
785  	bc.tmp = slices.Grow(bc.tmp[:0], len(peers))[:len(peers)]
786  	hash := siphash.New(bc.key[:])
787  	for i, peer := range peers {
788  		hash.Reset()
789  		hash.Write(bc.self[:])
790  		hash.Write(peer.Peer.Peer.ID().Bytes())
791  		hash.Write(txSender[:])
792  		bc.tmp[i] = broadcastPeer{peer, hash.Sum64()}
793  	}
794  
795  	// Sort by score.
796  	slices.SortFunc(bc.tmp, func(a, b broadcastPeer) int {
797  		return cmp.Compare(a.score, b.score)
798  	})
799  
800  	// Take top n.
801  	clear(bc.buffer)
802  	n := int(math.Ceil(math.Sqrt(float64(len(bc.tmp)))))
803  	for i := range n {
804  		bc.buffer[bc.tmp[i].p] = struct{}{}
805  	}
806  	return bc.buffer
```

**reth: push to round(sqrt(n)), announce to all other nodes**

The default propagation mode is `Sqrt`. The first `round(sqrt(n))` nodes in the (randomly ordered) peer map get full
transactions, all others hashes.

[`crates/net/network/src/transactions/config.rs:74-94`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/config.rs#L74-L94)

```rust
74  #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
75  #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
76  pub enum TransactionPropagationMode {
77      /// Send full transactions to sqrt of current peers.
78      #[default]
79      Sqrt,
80      /// Always send transactions in full.
81      All,
82      /// Send full transactions to a maximum number of peers
83      Max(usize),
84  }
85  
86  impl TransactionPropagationMode {
87      /// Returns the number of peers full transactions should be propagated to.
88      pub(crate) fn full_peer_count(&self, peer_count: usize) -> usize {
89          match self {
90              Self::Sqrt => (peer_count as f64).sqrt().round() as usize,
91              Self::All => peer_count,
92              Self::Max(max) => peer_count.min(*max),
93          }
94      }
```

[`crates/net/network/src/transactions/mod.rs:985-1002`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L985-L1002)

```rust
 985          // send full transactions to a set of the connected peers based on the configured mode
 986          let max_num_full = self.config.propagation_mode.full_peer_count(self.peers.len());
 987  
 988          // Note: Assuming ~random~ order due to random state of the peers map hasher
 989          let mut num_full_peers = 0;
 990          for (peer_id, peer) in &mut self.peers {
 991              if !self.policies.propagation_policy().can_propagate(peer) {
 992                  // skip peers we should not propagate to
 993                  continue
 994              }
 995  
 996              // determine whether to send full tx objects or hashes.
 997              let mut builder = if num_full_peers < max_num_full {
 998                  num_full_peers += 1;
 999                  PropagateTransactionsBuilder::full(peer.version, to_propagate.len())
1000              } else {
1001                  PropagateTransactionsBuilder::pooled(peer.version, to_propagate.len())
1002              };
```

**Nethermind: only announcements, to all connected nodes**

Transactions received from other nodes are collected and sent to every connected node with `sendFullTx = false`. For
eth/68, that means a `NewPooledTransactionHashes` message.

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:371-389`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L371-L389)

```csharp
371          private void TimerOnElapsed(object? sender, EventArgs args)
372          {
373              [MethodImpl(MethodImplOptions.AggressiveInlining)]
374              void NotifyPeers()
375              {
376                  lock (_accumulatedTxsLock)
377                  {
378                      (_accumulatedTemporaryTxs, _txsToSend) = (_txsToSend, _accumulatedTemporaryTxs);
379                  }
380  
381                  if (_logger.IsTrace) _logger.Trace($"Broadcasting transactions to all peers");
382  
383                  foreach ((_, ITxPoolPeer peer) in _peers)
384                  {
385                      Notify(peer, _txsToSend, false);
386                  }
387  
388                  _txsToSend.Reset();
389              }
```

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:403-409`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L403-L409)

```csharp
403          private void Notify(ITxPoolPeer peer, IEnumerable<Transaction> txs, bool sendFullTx)
404          {
405              if (CanGossipTransactions)
406              {
407                  try
408                  {
409                      peer.SendNewTransactions(txs.Where(_gossipFilter), sendFullTx);
```

[`src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V68/Eth68ProtocolHandler.cs:377-385`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V68/Eth68ProtocolHandler.cs#L377-L385)

```csharp
377      protected override void SendNewTransactionsCore(IEnumerable<Transaction> txs, bool sendFullTx)
378      {
379          if (sendFullTx)
380          {
381              base.SendNewTransactionsCore(txs, sendFullTx);
382              return;
383          }
384  
385          ArrayPoolList<byte> types = new(NewPooledTransactionHashesMessage68.MaxCount);
```

**Besu: push to round(sqrt(n)), announce to all other nodes**

The connected nodes are shuffled; the first `round(sqrt(n))` get full transactions, the remaining ones hashes.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java:94-133`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java#L94-L133)

```java
 94    public void onTransactionsAdded(final Collection<Transaction> transactions) {
 95      final int currPeerCount = ethContext.getEthPeers().peerCount();
 96      if (currPeerCount == 0) {
 97        return;
 98      }
 99  
100      final int numPeersToSendFullTransactions = (int) Math.round(Math.sqrt(currPeerCount));
101  
102      final Map<Boolean, List<Transaction>> transactionByBroadcastMode =
103          transactions.stream()
104              .collect(
105                  Collectors.partitioningBy(
106                      tx -> ANNOUNCE_HASH_ONLY_TX_TYPES.contains(tx.getType())));
107  
108      final List<EthPeer> peers =
109          ethContext
110              .getEthPeers()
111              .streamAvailablePeers()
112              .map(EthPeerImmutableAttributes::ethPeer)
113              .collect(Collectors.toCollection(ArrayList::new));
114  
115      Collections.shuffle(peers, random);
116  
117      final int actualNumPeersToSendFullTransactions =
118          Math.min(numPeersToSendFullTransactions, peers.size());
119  
120      final List<EthPeer> sendFullTransactionsPeers =
121          peers.subList(0, actualNumPeersToSendFullTransactions);
122      final List<EthPeer> sendOnlyHashesPeers =
123          peers.subList(actualNumPeersToSendFullTransactions, peers.size());
124  
125      LOG.atTrace()
126          .setMessage("Sending full transactions to {} peers, transaction hashes only to {} peers")
127          .addArgument(sendFullTransactionsPeers::size)
128          .addArgument(sendOnlyHashesPeers::size)
129          .log();
130  
131      sendToOnlyHashPeers(transactionByBroadcastMode, sendOnlyHashesPeers);
132      sendToFullTransactionsPeers(transactionByBroadcastMode, sendFullTransactionsPeers);
133    }
```

**Erigon: push to 3 random nodes, announce to 6 random nodes**

Remote transactions are pushed to `remoteTxnsBroadcastMaxPeers` (3) and announced to twice as many random nodes.

[`txnprovider/txpool/pool.go:2567-2570`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2567-L2570)

```go
2567  				// broadcast remote transactions
2568  				const remoteTxnsBroadcastMaxPeers uint64 = 3
2569  				p.p2pSender.BroadcastPooledTxns(remoteTxnRlps, remoteTxnsBroadcastMaxPeers)
2570  				p.p2pSender.AnnouncePooledTxns(remoteTxnTypes, remoteTxnSizes, remoteTxnHashes, remoteTxnsBroadcastMaxPeers*2)
```

[`txnprovider/txpool/send.go:63-64`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/send.go#L63-L64)

```go
63  // Broadcast given RLPs to random peers
64  func (f *Send) BroadcastPooledTxns(rlps [][]byte, maxPeers uint64) (txnSentTo []int) {
```

[`txnprovider/txpool/send.go:108`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/send.go#L108)

```go
108  func (f *Send) AnnouncePooledTxns(types []byte, sizes []uint32, hashes Hashes, maxPeers uint64) (hashSentTo []int) {
```

## Waits before requesting an announced transaction

**Geth: up to 500 ms**

The fetcher waits `txArriveTimeout` for the transaction to arrive by push before it requests the hash.

[`eth/fetcher/tx_fetcher.go:69-71`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/fetcher/tx_fetcher.go#L69-L71)

```go
69  	// txArriveTimeout is the time allowance before an announced transaction is
70  	// explicitly requested.
71  	txArriveTimeout = 500 * time.Millisecond
```

**reth: 0 ms**

The fetcher runs no timers: an announced hash is queued for the announcing node and requested as soon as that node
has no request in flight.

[`crates/net/network/src/transactions/fetcher.rs:13-18`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/fetcher.rs#L13-L18)

```rust
13  //! A hash remembers the peers that announced it as candidates. Each peer keeps a FIFO queue of
14  //! hashes to request, and the first peers to announce a hash get it queued right away. Later
15  //! announcers are only remembered, so that a hash is not given up on when the first announcers
16  //! fail to deliver it, without costing a queue entry per announcement. A request for an idle peer
17  //! is built by draining its queue in the order the announcements were processed, skipping hashes
18  //! that are being fetched from another peer or are not tracked anymore, until the request is
```

[`crates/net/network/src/transactions/fetcher.rs:33-34`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/fetcher.rs#L33-L34)

```rust
33  //! Request timeouts are enforced by the peer's session, which resolves the request with
34  //! [`RequestError::Timeout`], so the fetcher does not run any timers. A first timeout is retried
```

**Nethermind: 0 ms**

The eth/68 handler requests the announced hashes directly while it processes the announcement.

[`src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V68/Eth68ProtocolHandler.cs:112-119`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V68/Eth68ProtocolHandler.cs#L112-L119)

```csharp
112          TxPool.Metrics.PendingTransactionsHashesReceived += message.Hashes.Count;
113  
114          foreach (ref readonly ValueHash256 hash in message.Hashes.AsSpan())
115              NotifiedTransactions.Set(in hash);
116  
117          long startTime = Logger.IsTrace ? Stopwatch.GetTimestamp() : 0;
118  
119          RequestPooledTransactions(message.Hashes, message.Sizes, message.Types);
```

**Besu: 500 ms**

Announced hashes are buffered for `ETH65_TRX_ANNOUNCED_BUFFERING_PERIOD` before Besu requests them.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java:41`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java#L41)

```java
41      Duration ETH65_TRX_ANNOUNCED_BUFFERING_PERIOD = Duration.ofMillis(500);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/NewPooledTransactionHashesMessageProcessor.java:118-130`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/NewPooledTransactionHashesMessageProcessor.java#L118-L130)

```java
118                            peer,
119                            new BufferedGetPooledTransactionsFromPeerFetcher(
120                                ethContext,
121                                peer,
122                                transactionPool,
123                                transactionTracker,
124                                maxTransactionsMessageSize)),
125                        transactionPoolConfiguration
126                            .getUnstable()
127                            .getEth65TrxAnnouncedBufferingPeriod(),
128                        transactionPoolConfiguration
129                            .getUnstable()
130                            .getEth65TrxAnnouncedBufferingPeriod()));
```

**Erigon: up to 250 ms**

Incoming transaction messages, announcements included, are collected and handled in batches every 250 ms.

[`txnprovider/txpool/fetch.go:400-405`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/fetch.go#L400-L405)

```go
400  	// Start ticker goroutine to flush batch.
401  	// Reduced from 1s to 250ms to lower worst-case latency between receiving
402  	// a POOLED_TRANSACTIONS_66 response and the transaction entering the pool.
403  	// This matters for block builders that need freshly-gossiped transactions
404  	// (e.g. multi-client blob tx ordering tests with a 2s payload window).
405  	ticker := time.NewTicker(250 * time.Millisecond)
```

## Waits before announcing a received transaction

**Geth: 0 ms**

The broadcast loop handles each `NewTxsEvent` as it arrives.

[`eth/handler.go:609-620`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L609-L620)

```go
609  // txBroadcastLoop announces new transactions to connected peers.
610  func (h *handler) txBroadcastLoop() {
611  	defer h.wg.Done()
612  	for {
613  		select {
614  		case event := <-h.txsCh:
615  			h.BroadcastTransactions(event.Txs)
616  		case <-h.txsSub.Err():
617  			return
618  		}
619  	}
620  }
```

**reth: 0 ms**

New pending transactions are propagated when the listener delivers them.

[`crates/net/network/src/transactions/mod.rs:822-833`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L822-L833)

```rust
822      fn on_new_pending_transactions(&mut self, hashes: Vec<TxHash>) {
823          // We intentionally do not gate this on initial sync.
824          // During initial sync we skip importing tx announcements from peers in
825          // `on_new_pooled_transaction_hashes`, so transactions reaching this path are local.
826          if self.network.tx_gossip_disabled() {
827              return
828          }
829  
830          trace!(target: "net::tx", num_hashes=?hashes.len(), "Start propagating transactions");
831  
832          self.propagate_all(hashes);
833      }
```

**Nethermind: up to 1 s**

`BroadcastOnce` only adds a transaction to a list. A timer with a period of 1000 ms sends the list to all connected
nodes.

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:101-104`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L101-L104)

```csharp
101              _timer = timerFactory.CreateTimer(TimeSpan.FromMilliseconds(1000));
102              _timer.Elapsed += TimerOnElapsed;
103              _timer.AutoReset = false;
104              _timer.Start();
```

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:144-151`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L144-L151)

```csharp
144          private void BroadcastOnce(Transaction tx)
145          {
146              Transaction broadcastTx = PrecomputeBlobAnnouncement(tx);
147              lock (_accumulatedTxsLock)
148              {
149                  _accumulatedTemporaryTxs.Add(broadcastTx);
150              }
151          }
```

[`src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs:371-389`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxBroadcaster.cs#L371-L389)

```csharp
371          private void TimerOnElapsed(object? sender, EventArgs args)
372          {
373              [MethodImpl(MethodImplOptions.AggressiveInlining)]
374              void NotifyPeers()
375              {
376                  lock (_accumulatedTxsLock)
377                  {
378                      (_accumulatedTemporaryTxs, _txsToSend) = (_txsToSend, _accumulatedTemporaryTxs);
379                  }
380  
381                  if (_logger.IsTrace) _logger.Trace($"Broadcasting transactions to all peers");
382  
383                  foreach ((_, ITxPoolPeer peer) in _peers)
384                  {
385                      Notify(peer, _txsToSend, false);
386                  }
387  
388                  _txsToSend.Reset();
389              }
```

**Besu: 0 ms**

The pool calls the broadcaster right after adding the transactions.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:237-238`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L237-L238)

```java
237      if (!addedTransactions.isEmpty()) {
238        transactionBroadcaster.onTransactionsAdded(addedTransactions);
```

**Erigon: 0 ms (see the remark below)**

Erigon processes received transactions every `ProcessRemoteTxnsEvery` (100 ms) and announces those that entered
pending in the same step, without a further delay.

[`txnprovider/txpool/txpoolcfg/txpoolcfg.go:72`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/txpoolcfg/txpoolcfg.go#L72)

```go
72  	ProcessRemoteTxnsEvery: 100 * time.Millisecond,
```

[`txnprovider/txpool/pool.go:2436-2441`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2436-L2441)

```go
2436  		case <-processRemoteTxnsEvery.C:
2437  			if !p.Started() {
2438  				continue
2439  			}
2440  
2441  			if err := p.processRemoteTxns(ctx); err != nil {
```

## Replacement must pay at least

**Geth: +10 %**

[`core/txpool/legacypool/legacypool.go:163`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L163)

```go
163  	PriceBump:  10,
```

**reth: +10 %**

[`crates/transaction-pool/src/config.rs:23-24`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/config.rs#L23-L24)

```rust
23  /// Default price bump (in %) for the transaction pool underpriced check.
24  pub const DEFAULT_PRICE_BUMP: u128 = 10;
```

**Nethermind: +10 %**

Both the fee cap and the tip of the new transaction must exceed those of the old one by a tenth.

[`src/Nethermind/Nethermind.TxPool/Comparison/CompareReplacedTxByFee.cs:19-21`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Comparison/CompareReplacedTxByFee.cs#L19-L21)

```csharp
19          // To replace old transaction, new transaction needs to have fee higher by at least 10% (1/10) of current fee.
20          // It is required to avoid acceptance and propagation of transaction with almost the same fee as replaced one.
21          private const ulong PartOfFeeRequiredToIncrease = 10;
```

[`src/Nethermind/Nethermind.TxPool/Comparison/CompareReplacedTxByFee.cs:45-49`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/Comparison/CompareReplacedTxByFee.cs#L45-L49)

```csharp
45              UInt256 bumpMaxFeePerGas = oldTx.MaxFeePerGas / PartOfFeeRequiredToIncrease;
46              if (oldTx.MaxFeePerGas + bumpMaxFeePerGas > newTx.MaxFeePerGas) return TxComparisonResult.KeepOld;
47  
48              UInt256 bumpMaxPriorityFeePerGas = oldTx.MaxPriorityFeePerGas / PartOfFeeRequiredToIncrease;
49              int result = (oldTx.MaxPriorityFeePerGas + bumpMaxPriorityFeePerGas).CompareTo(newTx.MaxPriorityFeePerGas);
```

**Besu: +10 %**

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java:93`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolConfiguration.java#L93)

```java
93    Percentage DEFAULT_PRICE_BUMP = Percentage.fromInt(10);
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java:318-321`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java#L318-L321)

```java
318      final TransactionPoolReplacementHandler transactionReplacementHandler =
319          new TransactionPoolReplacementHandler(
320              transactionPoolConfiguration.getPriceBump(),
321              transactionPoolConfiguration.getBlobPriceBump());
```

**Erigon: +10 %**

[`txnprovider/txpool/txpoolcfg/txpoolcfg.go:84`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/txpoolcfg/txpoolcfg.go#L84)

```go
84  	PriceBump:          10,   // Price bump percentage to replace an already existing transaction
```

## Terminates transaction gossip

**Geth: during initial sync**

All transaction messages are dropped while `AcceptTxs` returns false. The flag is set once, when the initial sync
completes, and never cleared again.

[`eth/handler_eth.go:54-58`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler_eth.go#L54-L58)

```go
54  // AcceptTxs retrieves whether transaction processing is enabled on the node
55  // or if inbound transactions should simply be dropped.
56  func (h *ethHandler) AcceptTxs() bool {
57  	return h.synced.Load()
58  }
```

[`eth/protocols/eth/handlers.go:607-612`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/protocols/eth/handlers.go#L607-L612)

```go
607  func handleNewPooledTransactionHashes(backend Backend, msg Decoder, peer *Peer) error {
608  	// New transaction announcement arrived, make sure we have
609  	// a valid and fresh chain to handle them
610  	if !backend.AcceptTxs() {
611  		return nil
612  	}
```

[`eth/handler.go:622-626`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L622-L626)

```go
622  // enableSyncedFeatures enables the post-sync functionalities when the initial
623  // sync is finished.
624  func (h *handler) enableSyncedFeatures() {
625  	h.synced.Store(true)
626  }
```

**reth: during initial sync**

Announcements and transactions are ignored while the node is initially syncing, and no pool is announced to new
connections. Operators can also restrict propagation to trusted nodes or turn it off.

[`crates/net/network/src/transactions/mod.rs:655-666`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L655-L666)

```rust
655      /// Request handler for an incoming `NewPooledTransactionHashes`
656      fn on_new_pooled_transaction_hashes(
657          &mut self,
658          peer_id: PeerId,
659          msg: NewPooledTransactionHashes,
660      ) {
661          // If the node is initially syncing, ignore transactions
662          if self.network.is_initially_syncing() {
663              return
664          }
665          if self.network.tx_gossip_disabled() {
666              return
```

[`crates/net/network/src/transactions/mod.rs:1333-1336`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L1333-L1336)

```rust
1333          // If the node is pipeline syncing, ignore transactions
1334          if self.network.is_initially_syncing() {
1335              return
1336          }
```

[`crates/net/network/src/transactions/mod.rs:1208-1214`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L1208-L1214)

```rust
1208          // Send a `NewPooledTransactionHashes` to the peer with up to
1209          // `SOFT_LIMIT_COUNT_HASHES_IN_NEW_POOLED_TRANSACTIONS_BROADCAST_MESSAGE`
1210          // transactions in the pool.
1211          if self.network.is_initially_syncing() || self.network.tx_gossip_disabled() {
1212              trace!(target: "net::tx", ?peer_id, "Skipping transaction broadcast: node syncing or gossip disabled");
1213              return
1214          }
```

[`crates/net/network/src/transactions/config.rs:212-234`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/config.rs#L212-L234)

```rust
212  /// Determines which peers pending transactions are propagated to.
213  #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Display)]
214  #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
215  pub enum TransactionPropagationKind {
216      /// Propagate transactions to all peers.
217      ///
218      /// No restrictions
219      #[default]
220      All,
221      /// Propagate transactions to only trusted peers.
222      Trusted,
223      /// Do not propagate transactions
224      None,
225  }
226  
227  impl<N: NetworkPrimitives> TransactionPropagationPolicy<N> for TransactionPropagationKind {
228      fn can_propagate(&self, peer: &mut PeerMetadata<N>) -> bool {
229          match self {
230              Self::All => true,
231              Self::Trusted => peer.peer_kind.is_trusted(),
232              Self::None => false,
233          }
234      }
```

**Nethermind: while synchronizing**

`AcceptTxWhenNotSynced` is false, so the pool rejects remote transactions whenever the node is syncing, not only
during the initial sync. The gossip policy listens to transactions only in the `WaitingForBlock` mode.

[`src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs:39`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPoolConfig.cs#L39)

```csharp
39      public bool AcceptTxWhenNotSynced { get; set; } = false;
```

[`src/Nethermind/Nethermind.TxPool/TxPool.cs:1746-1752`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPool.cs#L1746-L1752)

```csharp
1746              if (!AcceptTxWhenNotSynced &&
1747                  _headInfo.IsSyncing &&
1748                  // If local tx allow it to be accepted even when syncing
1749                  !startBroadcast)
1750              {
1751                  PooledBlobBuffers.Return(tx);
1752                  return AcceptTxResult.Syncing;
```

[`src/Nethermind/Nethermind.Synchronization/ParallelSync/SyncedTxGossipPolicy.cs:34-35`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Synchronization/ParallelSync/SyncedTxGossipPolicy.cs#L34-L35)

```csharp
34      private bool ShouldListen(SyncMode syncMode) =>
35          _acceptTxWhenNotSynced || (syncMode & SyncMode.WaitingForBlock) != 0;
```

**Besu: more than 5 blocks behind**

The pool and both transaction message handlers are disabled when the sync state reports the node out of sync, which
is the case more than `DEFAULT_IN_SYNC_TOLERANCE` (5) blocks behind the best known head. Disabling replaces the pool
by an empty one.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java:190-208`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java#L190-L208)

```java
190      syncState.subscribeInSync(
191          isInSync -> {
192            if (isInSync != transactionPool.isEnabled()) {
193              if (isInSync && syncState.isInitialSyncPhaseDone()) {
194                LOG.info("Node is in sync, enabling transaction handling");
195                enableTransactionHandling(
196                    transactionTracker,
197                    transactionPool,
198                    transactionsMessageHandler,
199                    pooledTransactionsMessageHandler);
200              } else {
201                if (transactionPool.isEnabled()) {
202                  LOG.info("Node out of sync, disabling transaction handling");
203                  disableTransactionHandling(
204                      transactionPool, transactionsMessageHandler, pooledTransactionsMessageHandler);
205                }
206              }
207            }
208          });
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java:224-231`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPoolFactory.java#L224-L231)

```java
224    private static void disableTransactionHandling(
225        final TransactionPool transactionPool,
226        final TransactionsMessageHandler transactionsMessageHandler,
227        final NewPooledTransactionHashesMessageHandler pooledTransactionsMessageHandler) {
228      transactionPool.setDisabled();
229      transactionsMessageHandler.setDisabled();
230      pooledTransactionsMessageHandler.setDisabled();
231    }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:744-759`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L744-L759)

```java
744    public CompletableFuture<Void> setDisabled() {
745      if (isEnabled()) {
746        isPoolEnabled.set(false);
747        subscribeConnectId.ifPresent(ethContext.getEthPeers()::unsubscribeConnect);
748        pendingTransactionsListenersProxy.unsubscribe();
749        mapOfBlobsInTransactionPool.clear();
750        final CompletableFuture<Void> saveOperation =
751            saveRestoreManager
752                .saveToDisk(pendingTransactions)
753                .whenComplete(
754                    (_, t) -> {
755                      if (t != null) {
756                        LOG.error("Error while saving transaction pool to disk", t);
757                      }
758                    });
759        pendingTransactions = new DisabledPendingTransactions();
```

[`ethereum/core/src/main/java/org/hyperledger/besu/ethereum/core/Synchronizer.java:28`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/core/src/main/java/org/hyperledger/besu/ethereum/core/Synchronizer.java#L28)

```java
28    long DEFAULT_IN_SYNC_TOLERANCE = 5;
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/sync/state/SyncState.java:114-115`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/sync/state/SyncState.java#L114-L115)

```java
114    public long subscribeInSync(final InSyncListener listener) {
115      return subscribeInSync(listener, Synchronizer.DEFAULT_IN_SYNC_TOLERANCE);
```

**Erigon: never**

The fetcher checks only that the pool has started, and adding remote transactions checks only the `NoGossip` option.
Neither depends on the sync state.

[`txnprovider/txpool/fetch.go:358-370`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/fetch.go#L358-L370)

```go
358  	flushBatch := func() {
359  		batchLock.Lock()
360  		if len(batch) == 0 {
361  			batchLock.Unlock()
362  			return
363  		}
364  		toProcess := batch
365  		batch = make([]*sentryproto.InboundMessage, 0, 256)
366  		batchLock.Unlock()
367  
368  		if !f.pool.Started() {
369  			return
370  		}
```

[`txnprovider/txpool/pool.go:941-947`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L941-L947)

```go
941  func (p *TxPool) AddRemoteTxns(_ context.Context, newTxns TxnSlots, peerID PeerID, sentry sentryproto.SentryClient) {
942  	if p.cfg.NoGossip {
943  		// if no gossip, then
944  		// disable adding remote transactions
945  		// consume remote txn from fetch
946  		return
947  	}
```

## Serving rules used by the monitor

The monitor (Section IV-B) relies on three further rules.

### Answers a query from the whole pool, also for transactions it never announced

**Geth: yes**

The answer looks up `pool.all`, which holds pending and queued transactions.

[`eth/protocols/eth/handlers.go:657-677`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/protocols/eth/handlers.go#L657-L677)

```go
657  func answerGetPooledTransactions(backend Backend, query GetPooledTransactionsRequest, version uint) ([]common.Hash, []rlp.RawValue) {
658  	// Gather transactions until the fetch or network limits is reached
659  	var (
660  		bytes  int
661  		hashes []common.Hash
662  		txs    []rlp.RawValue
663  	)
664  	for i, hash := range query {
665  		if bytes >= softResponseLimit || i >= maxPooledTxServe {
666  			break
667  		}
668  		// Retrieve the requested transaction, skipping if unknown to us
669  		encoded := backend.TxPool().GetRLP(hash, version)
670  		if len(encoded) == 0 {
671  			continue
672  		}
673  		hashes = append(hashes, hash)
674  		txs = append(txs, encoded)
675  		bytes += len(encoded)
676  	}
677  	return hashes, txs
```

[`core/txpool/legacypool/legacypool.go:1006-1008`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/core/txpool/legacypool/legacypool.go#L1006-L1008)

```go
1006  // GetRLP returns a RLP-encoded transaction if it is contained in the pool.
1007  func (pool *LegacyPool) GetRLP(hash common.Hash, _ uint) []byte {
1008  	tx := pool.all.Get(hash)
```

**reth: yes**

The answer takes every propagatable transaction of the pool, in any sub-pool.

[`crates/net/network/src/transactions/mod.rs:1117-1124`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L1117-L1124)

```rust
1117              let transactions = self.pool.get_pooled_transaction_elements(
1118                  request.0,
1119                  GetPooledTransactionLimit::ResponseSizeSoftLimit(
1120                      self.config
1121                          .transaction_fetcher_config
1122                          .soft_limit_byte_size_pooled_transactions_response,
1123                  ),
1124              );
```

[`crates/transaction-pool/src/pool/mod.rs:408-416`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/mod.rs#L408-L416)

```rust
408      pub fn append_pooled_transaction_elements(
409          &self,
410          tx_hashes: &[TxHash],
411          limit: GetPooledTransactionLimit,
412          out: &mut Vec<<<V as TransactionValidator>::Transaction as PoolTransaction>::Pooled>,
413      ) where
414          <V as TransactionValidator>::Transaction: EthPoolTransaction,
415      {
416          let transactions = self.get_all_propagatable(tx_hashes);
```

[`crates/transaction-pool/src/pool/mod.rs:1315-1323`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/mod.rs#L1315-L1323)

```rust
1315      fn get_all_propagatable(
1316          &self,
1317          txs: &[TxHash],
1318      ) -> Vec<Arc<ValidPoolTransaction<T::Transaction>>> {
1319          if txs.is_empty() {
1320              return Vec::new()
1321          }
1322          let pool = self.get_pool_data();
1323          txs.iter().filter_map(|tx| pool.get(tx).filter(|tx| tx.propagate)).collect()
```

**Nethermind: yes**

The answer looks up the transaction collection, the blob store and local transactions.

[`src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs:139-141`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs#L139-L141)

```csharp
139          internal ValueTask<PooledTransactionsMessage> FulfillPooledTransactionsRequest(GetPooledTransactionsMessage msg, CancellationToken cancellationToken)
140          {
141              ArrayPoolList<Transaction> txsToSend = new(Math.Min(msg.Hashes.Count, MaxNumberOfTxsInOneMsg));
```

[`src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs:200-201`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs#L200-L201)

```csharp
200          protected virtual bool TryGetPooledTransactionToServe(in ValueHash256 hash, [NotNullWhen(true)] out Transaction? tx)
201              => _txPool.TryGetPendingTransaction(hash, out tx);
```

[`src/Nethermind/Nethermind.TxPool/TxPool.cs:2915-2918`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPool.cs#L2915-L2918)

```csharp
2915          public bool TryGetPendingTransaction(in ValueHash256 hash, [NotNullWhen(true)] out Transaction? transaction) =>
2916              _transactions.TryGetValue(hash, out transaction)
2917              || _blobTransactions.TryGetValue(hash, out transaction)
2918              || _broadcaster.TryGetPersistentTx(hash, out transaction);
```

**Besu: yes**

The lookup walks from the prioritized layer through the ready layer to the sparse layer.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/manager/EthServer.java:443-450`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/manager/EthServer.java#L443-L450)

```java
443      for (final Hash hash : hashesToProcess) {
444        if (requestedCount >= requestLimit) {
445          break;
446        }
447        requestedCount++;
448        final Optional<Transaction> maybeTx = transactionPool.getTransactionByHash(hash);
449        if (maybeTx.isEmpty()) {
450          continue;
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/AbstractTransactionsLayer.java:134-141`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/AbstractTransactionsLayer.java#L134-L141)

```java
134    @Override
135    public Optional<PendingTransaction> getByHash(final Hash transactionHash) {
136      final var currLayerTx = pendingTransactions.get(transactionHash);
137      if (currLayerTx == null) {
138        return nextLayer.getByHash(transactionHash);
139      }
140      return Optional.of(currLayerTx);
141    }
```

**Erigon: yes**

The answer looks up `byHash`, which holds all sub-pools.

[`txnprovider/txpool/fetch.go:554-559`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/fetch.go#L554-L559)

```go
554  	case sentryproto.MessageId_GET_POOLED_TRANSACTIONS_66:
555  		// TODO: handleInboundMessage is single-threaded - means it can accept as argument couple buffers (or analog of txParseContext). Protobuf encoding will copy data anyway, but DirectClient doesn't
556  		var encodedRequest []byte
557  		var messageID sentryproto.MessageId
558  		messageID = sentryproto.MessageId_POOLED_TRANSACTIONS_66
559  		requestID, hashes, _, err := ParseGetPooledTransactions66(req.Data, 0, nil)
```

[`txnprovider/txpool/pool.go:568-572`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L568-L572)

```go
568  func (p *TxPool) getRlpLocked(tx kv.Tx, hash []byte) (rlpTxn []byte, sender common.Address, isLocal bool, err error) {
569  	txn, ok := p.byHash[string(hash)]
570  	if ok && txn.TxnSlot.Rlp != nil {
571  		return txn.TxnSlot.Rlp, p.senders.senderID2Addr[txn.TxnSlot.SenderID], txn.subPool&IsLocal > 0, nil
572  	}
```

### Marks a served transaction as known to the asking node

**Geth: yes**

After the reply, the hashes are added to the node's known transactions.

[`eth/protocols/eth/peer.go:224-234`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/protocols/eth/peer.go#L224-L234)

```go
224  // ReplyPooledTransactionsRLP is the response to RequestTxs.
225  func (p *Peer) ReplyPooledTransactionsRLP(id uint64, hashes []common.Hash, txs []rlp.RawValue) error {
226  	// Not packed into PooledTransactionsResponse to avoid RLP decoding
227  	if err := p2p.Send(p.rw, PooledTransactionsMsg, &PooledTransactionsRLPPacket{
228  		RequestId:                     id,
229  		PooledTransactionsRLPResponse: txs,
230  	}); err != nil {
231  		return err
232  	}
233  	p.knownTxs.Add(hashes...)
234  	return nil
```

**reth: yes**

[`crates/net/network/src/transactions/mod.rs:1127-1129`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L1127-L1129)

```rust
1127              // we sent a response at which point we assume that the peer is aware of the
1128              // transactions
1129              peer.seen_transactions.extend(transactions.iter().map(|tx| *tx.tx_hash()));
```

**Nethermind: no**

The request handler only builds and sends the answer.

[`src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs:130-137`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.Network/P2P/Subprotocols/Eth/V65/Eth65ProtocolHandler.cs#L130-L137)

```csharp
130          {
131              using GetPooledTransactionsMessage message = msg;
132              long startTime = Stopwatch.GetTimestamp();
133              Send(await FulfillPooledTransactionsRequest(message, cancellationToken));
134              if (Logger.IsTrace)
135                  Logger.Trace($"OUT {Counter:D5} {nameof(GetPooledTransactionsMessage)} to {Node:c} " +
136                               $"in {Stopwatch.GetElapsedTime(startTime).TotalMilliseconds:N0}ms");
137          }
```

**Besu: no**

The answer is built from the pool without updating the peer tracker.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/manager/EthServer.java:412-420`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/manager/EthServer.java#L412-L420)

```java
412    static MessageData constructGetPooledTransactionsResponse(
413        final TransactionPool transactionPool,
414        final EthPeer peer,
415        final MessageData message,
416        final int requestLimit,
417        final int maxMessageSize) {
418      final GetPooledTransactionsMessage getPooledTransactions =
419          GetPooledTransactionsMessage.readFrom(message);
420      final Iterable<Hash> hashes = getPooledTransactions.pooledTransactions();
```

**Erigon: no**

The request is answered from the pool; the node's known hashes are not updated.

[`txnprovider/txpool/fetch.go:554-559`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/fetch.go#L554-L559)

```go
554  	case sentryproto.MessageId_GET_POOLED_TRANSACTIONS_66:
555  		// TODO: handleInboundMessage is single-threaded - means it can accept as argument couple buffers (or analog of txParseContext). Protobuf encoding will copy data anyway, but DirectClient doesn't
556  		var encodedRequest []byte
557  		var messageID sentryproto.MessageId
558  		messageID = sentryproto.MessageId_POOLED_TRANSACTIONS_66
559  		requestID, hashes, _, err := ParseGetPooledTransactions66(req.Data, 0, nil)
```

### Announces its pool to a new connection

**Geth: pending transactions**

Hashes of all pending non-blob transactions.

[`eth/handler.go:381-383`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/handler.go#L381-L383)

```go
381  	// Propagate existing transactions. new transactions appearing
382  	// after this will be sent via broadcasts.
383  	h.syncTransactions(peer)
```

[`eth/sync.go:25-38`](https://github.com/ethereum/go-ethereum/blob/1df30b18d9ed35ee9d28ffd4648442c2204554ad/eth/sync.go#L25-L38)

```go
25  // syncTransactions starts sending all currently pending transactions to the given peer.
26  func (h *handler) syncTransactions(p *eth.Peer) {
27  	var hashes []common.Hash
28  	pending, _ := h.txpool.Pending(txpool.PendingFilter{BlobTxs: false})
29  	for _, batch := range pending {
30  		for _, tx := range batch {
31  			hashes = append(hashes, tx.Hash)
32  		}
33  	}
34  	if len(hashes) == 0 {
35  		return
36  	}
37  	p.AsyncSendPooledTransactionHashes(hashes)
38  }
```

**reth: all propagatable transactions**

Up to a soft limit of hashes, taken from all sub-pools, not only from pending.

[`crates/net/network/src/transactions/mod.rs:1208-1224`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/net/network/src/transactions/mod.rs#L1208-L1224)

```rust
1208          // Send a `NewPooledTransactionHashes` to the peer with up to
1209          // `SOFT_LIMIT_COUNT_HASHES_IN_NEW_POOLED_TRANSACTIONS_BROADCAST_MESSAGE`
1210          // transactions in the pool.
1211          if self.network.is_initially_syncing() || self.network.tx_gossip_disabled() {
1212              trace!(target: "net::tx", ?peer_id, "Skipping transaction broadcast: node syncing or gossip disabled");
1213              return
1214          }
1215  
1216          // skip peers we should not propagate to
1217          if !self.policies.propagation_policy().can_propagate(peer) {
1218              return
1219          }
1220  
1221          // Get transactions to broadcast
1222          let pooled_txs = self.pool.pooled_transactions_max(
1223              SOFT_LIMIT_COUNT_HASHES_IN_NEW_POOLED_TRANSACTIONS_BROADCAST_MESSAGE,
1224          );
```

[`crates/transaction-pool/src/pool/mod.rs:382-393`](https://github.com/paradigmxyz/reth/blob/d763342fa185e4e90ee79dc65f6a5706168b0bcb/crates/transaction-pool/src/pool/mod.rs#L382-L393)

```rust
382      pub fn pooled_transactions_max(
383          &self,
384          max: usize,
385      ) -> Vec<Arc<ValidPoolTransaction<T::Transaction>>> {
386          if max == 0 {
387              return Vec::new()
388          }
389  
390          let pool = self.get_pool_data();
391          let mut out = Vec::with_capacity(max.min(pool.all().len()));
392          out.extend(pool.all().transactions_iter().filter(|tx| tx.propagate).take(max).cloned());
393          out
```

**Nethermind: all transactions**

A snapshot of the whole pool, if the new node's head is known and less than 16 blocks ahead of ours.

[`src/Nethermind/Nethermind.TxPool/TxPool.cs:1651-1667`](https://github.com/NethermindEth/nethermind/blob/c4f1015be8b989dd609803cc50d3928d6e0dfd4f/src/Nethermind/Nethermind.TxPool/TxPool.cs#L1651-L1667)

```csharp
1651          public void AddPeer(ITxPoolPeer peer)
1652          {
1653              if (_broadcaster.AddPeer(peer))
1654              {
1655                  if (_logger.IsTrace) _logger.Trace($"Added a peer to TX pool: {peer}");
1656  
1657                  // Announce txs to newly connected peer only if we are synced. If chain head of the peer is higher by
1658                  // more than 16 blocks than our head, skip announcing txs as some of them are probably already processed
1659                  // Also skip announcing if peer's head number is shown as 0 as then we don't know peer's head block yet
1660                  if (peer.HeadNumber != 0 && peer.HeadNumber < _headInfo.HeadNumber + 16)
1661                  {
1662                      Transaction[] txSnapshot = _transactions.GetSnapshot();
1663                      Transaction[] blobTxSnapshot = _blobTransactions.GetSnapshot();
1664                      _broadcaster.AnnounceOnce(peer, txSnapshot);
1665                      _broadcaster.AnnounceOnce(peer, blobTxSnapshot);
1666                      if (_logger.IsTrace) _logger.Trace($"Announced {txSnapshot.Length} txs and {blobTxSnapshot.Length} blob txs to peer {peer}");
1667                  }
```

**Besu: prioritized transactions**

`getPendingTransactions` of the layered pool returns the prioritized layer only.

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java:159-163`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionPool.java#L159-L163)

```java
159    @VisibleForTesting
160    void handleConnect(final EthPeer peer) {
161      transactionBroadcaster.relayTransactionPoolTo(
162          peer, pendingTransactions.getPendingTransactions());
163    }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java:369-372`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/layered/LayeredPendingTransactions.java#L369-L372)

```java
369    @Override
370    public synchronized List<PendingTransaction> getPendingTransactions() {
371      return prioritizedTransactions.getAll();
372    }
```

[`ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java:82-91`](https://github.com/hyperledger/besu/blob/e83703cdf863093b98ebe1d8719cd77cdf8639d8/ethereum/eth/src/main/java/org/hyperledger/besu/ethereum/eth/transactions/TransactionBroadcaster.java#L82-L91)

```java
82    public void relayTransactionPoolTo(
83        final EthPeer peer, final Collection<PendingTransaction> pendingTransactions) {
84      if (!pendingTransactions.isEmpty()) {
85        LOG.trace(
86            "Send all txpool hashes, size={}, to newly connected peer={}",
87            pendingTransactions.size(),
88            peer);
89        sendTransactionHashes(toTransactionList(pendingTransactions), List.of(peer));
90      }
91    }
```

**Erigon: all transactions**

Every 5 s, nodes that connected since the last round get the hashes of all transactions in the pool.

[`txnprovider/txpool/pool.go:2572-2587`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L2572-L2587)

```go
2572  		case <-syncToNewPeersEvery.C: // new peer
2573  			newPeers := p.recentlyConnectedPeers.GetAndClean()
2574  			if len(newPeers) == 0 {
2575  				continue
2576  			}
2577  			if p.cfg.NoGossip {
2578  				// avoid transaction gossiping for new peers
2579  				p.logger.Debug("[txpool] txn gossip disabled", "state", "sync new peers")
2580  				continue
2581  			}
2582  			t := time.Now()
2583  			var hashes Hashes
2584  			var types []byte
2585  			var sizes []uint32
2586  			types, sizes, hashes = p.AppendAllAnnouncements(types, sizes, hashes[:0])
2587  			go p.p2pSender.PropagatePooledTxnsToPeersList(newPeers, types, sizes, hashes)
```

[`txnprovider/txpool/pool.go:590-597`](https://github.com/erigontech/erigon/blob/7539da15473efd23e1d7d2660ad39782b3137e6f/txnprovider/txpool/pool.go#L590-L597)

```go
590  func (p *TxPool) AppendAllAnnouncements(types []byte, sizes []uint32, hashes []byte) ([]byte, []uint32, []byte) {
591  	p.lock.Lock()
592  	defer p.lock.Unlock()
593  	for hash, txn := range p.byHash {
594  		types = append(types, txn.TxnSlot.TxType())
595  		sizes = append(sizes, txn.TxnSlot.Size)
596  		hashes = append(hashes, hash...)
597  	}
```

## Remarks

- reth and Erigon count all stored transactions of a sender towards the limit of 16, not only pending ones (see the
  per-sender row).
- reth and Erigon announce their whole pool, including queued and base fee transactions, to a node that has just
  connected, while new transactions are only propagated from pending. A class N or U transaction can therefore reach
  a node that connects later.
- Besu checks only the value, not the gas cost, against the balance when it admits a transaction from the network.
- Erigon handles received transactions in batches every 100 ms, so its announcements can lag the arrival by up to
  that time.
