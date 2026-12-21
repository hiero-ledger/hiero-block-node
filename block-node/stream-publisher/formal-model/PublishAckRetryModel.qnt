// SPDX-License-Identifier: Apache-2.0

/// Bounded publish contract for healthy connections and successful, ordered storage callbacks.
module PublishAckRetryModel {
  const PUBS: Set[str]
  const BASE_BLOCK: int
  const MAX_BLOCK: int

  type Reply = Ack(int) | Skip(int)
  type Publisher = {
    nextHeader: int,
    streaming: int,
    replies: List[Reply],
    readPos: int,
    acknowledged: int,
  }
  type State = {
    publishers: str -> Publisher,
    suppliers: int -> str,
    completed: List[int],
    forwarded: Set[int],
    verified: Set[int],
    stored: Set[int],
  }
  var state: State

  action init = {
    val prefix = 0.to(BASE_BLOCK)
    state' = {
      publishers: PUBS.mapBy(_ => {
        nextHeader: BASE_BLOCK + 1,
        streaming: -1,
        replies: [],
        readPos: 0,
        acknowledged: BASE_BLOCK,
      }),
      suppliers: Map(),
      completed: [],
      forwarded: prefix,
      verified: prefix,
      stored: prefix,
    }
  }

  pure def prefixPresent(blocks: Set[int], n: int): bool = 0.to(n).forall(b => blocks.contains(b))
  pure def readAll(ps: Publisher): bool = ps.readPos == ps.replies.length()

  /// The first header wins. Later offers get a skip, followed by a covering ACK
  /// when the block has already reached storage.
  action actSendHeader(p: str, n: int): bool = {
    val ps = state.publishers.get(p)
    all {
      n == ps.nextHeader,
      n <= MAX_BLOCK,
      ps.streaming == -1,
      readAll(ps),
      if (state.suppliers.keys().contains(n)) {
        val skipped = ps.replies.append(Skip(n))
        val latestStored = state.stored.fold(BASE_BLOCK, (a, b) => if (b > a) b else a)
        val replies = if (state.stored.contains(n)) skipped.append(Ack(latestStored)) else skipped
        state' = { ...state, publishers: state.publishers.set(p, { ...ps, replies: replies }) }
      } else {
        state' = { ...state,
          publishers: state.publishers.set(p, { ...ps, streaming: n }),
          suppliers: state.suppliers.put(n, p),
        }
      },
    }
  }

  /// Completion is a publisher event. Distinct senders can finish their transfers in either order.
  action actSendEnd(p: str, n: int): bool = {
    val ps = state.publishers.get(p)
    all {
      ps.streaming == n,
      readAll(ps),
      state' = { ...state,
        publishers: state.publishers.set(p, { ...ps, streaming: -1, nextHeader: n + 1 }),
        completed: state.completed.append(n),
      },
    }
  }

  action actForward(n: int): bool = all {
    state.completed.indices().exists(i => state.completed[i] == n),
    prefixPresent(state.forwarded, n - 1),
    not(state.forwarded.contains(n)),
    state' = { ...state, forwarded: state.forwarded.union(Set(n)) },
  }

  action actVerifyOk(n: int): bool = all {
    state.forwarded.contains(n),
    prefixPresent(state.verified, n - 1),
    not(state.verified.contains(n)),
    state' = { ...state, verified: state.verified.union(Set(n)) },
  }

  action actPersistOk(n: int): bool = all {
    state.verified.contains(n),
    prefixPresent(state.stored, n - 1),
    not(state.stored.contains(n)),
    state' = { ...state,
      stored: state.stored.union(Set(n)),
      publishers: PUBS.mapBy(p => {
        val ps = state.publishers.get(p)
        { ...ps, replies: ps.replies.append(Ack(n)) }
      }),
    },
  }

  action actRecvReply(p: str): bool = {
    val ps = state.publishers.get(p)
    all {
      ps.readPos < ps.replies.length(),
      val observed = { ...ps, readPos: ps.readPos + 1 }
      val updated = match ps.replies[ps.readPos] {
        | Ack(a) => { ...observed, acknowledged: a }
        | Skip(b) => { ...observed, nextHeader: b + 1 }
      }
      state' = { ...state, publishers: state.publishers.set(p, updated) },
    }
  }

  /// Java replays these names and nondeterministic choices from the exported ITF trace.
  action step = {
    nondet p = PUBS.oneOf()
    nondet n = (BASE_BLOCK + 1).to(MAX_BLOCK).oneOf()
    any {
      actSendHeader(p, n),
      actSendEnd(p, n),
      actForward(n),
      actVerifyOk(n),
      actPersistOk(n),
      actRecvReply(p),
    }
  }

  pure def skipSettledAt(replies: List[Reply], i: int, n: int): bool =
    replies.indices().exists(j => j > i and match replies[j] {
      | Ack(a) => a >= n
      | _ => false
    })

  val AckSound = PUBS.forall(p => {
    val replies = state.publishers.get(p).replies
    replies.indices().forall(i => match replies[i] {
      | Ack(a) => prefixPresent(state.verified, a) and prefixPresent(state.stored, a)
      | _ => true
    })
  })

  val MonotonicAck = PUBS.forall(p => {
    val replies = state.publishers.get(p).replies
    replies.indices().forall(i => replies.indices().forall(j =>
      i >= j or match replies[i] {
        | Ack(a) => match replies[j] {
          | Ack(b) => a <= b
          | _ => true
        }
        | _ => true
      }
    ))
  })

  /// Once work and replies have drained, each skipped block must have a later covering ACK.
  val SystemQuiescent = and {
    PUBS.forall(p => {
      val ps = state.publishers.get(p)
      ps.streaming == -1 and ps.nextHeader > MAX_BLOCK and readAll(ps)
    }),
    state.suppliers.keys().forall(b => state.stored.contains(b)),
  }
  val SkipSettled = not(SystemQuiescent) or PUBS.forall(p => {
    val replies = state.publishers.get(p).replies
    replies.indices().forall(i => match replies[i] {
      | Skip(b) => skipSettledAt(replies, i, b)
      | _ => true
    })
  })
  val AllContractInvariants = and { AckSound, MonotonicAck, SkipSettled }

  /// Witness generation searches for completion and, separately, for two specific kinds of race.
  val AllBlocksStoredAndAcked = and {
    prefixPresent(state.verified, MAX_BLOCK),
    prefixPresent(state.stored, MAX_BLOCK),
    PUBS.forall(p => {
      val ps = state.publishers.get(p)
      readAll(ps) and ps.acknowledged >= MAX_BLOCK
    }),
  }
  val FirstSkipSettled = PUBS.exists(p => {
    val replies = state.publishers.get(p).replies
    replies.indices().exists(i => match replies[i] {
      | Skip(b) => b == BASE_BLOCK + 1 and skipSettledAt(replies, i, b)
      | _ => false
    })
  })
  val NotCleanDone = not(AllBlocksStoredAndAcked)
  val NotSkipAndSettled = not(AllBlocksStoredAndAcked and FirstSkipSettled)
  val NotSplitSuppliersSettled = not(and {
    AllBlocksStoredAndAcked,
    FirstSkipSettled,
    state.completed.indices().exists(i => state.completed.indices().exists(j =>
      i < j and state.completed[i] == BASE_BLOCK + 2 and state.completed[j] == BASE_BLOCK + 1
    )),
    state.suppliers.keys().contains(BASE_BLOCK + 1),
    state.suppliers.keys().contains(BASE_BLOCK + 2),
    state.suppliers.get(BASE_BLOCK + 1) != state.suppliers.get(BASE_BLOCK + 2),
  })
}

module est_clean_1pub {
  import PublishAckRetryModel(PUBS = Set("pubA"), BASE_BLOCK = 8, MAX_BLOCK = 10).*
}

module est_clean_2pub {
  import PublishAckRetryModel(PUBS = Set("pubA", "pubB"), BASE_BLOCK = 8, MAX_BLOCK = 10).*
}

module tests {
  import PublishAckRetryModel(PUBS = Set("pubA", "pubB"), BASE_BLOCK = 8, MAX_BLOCK = 10).*

  run cleanTwoPubSkipAndBlock10Before9Test =
    init
      .then(actSendHeader("pubA", 9))
      .then(actSendHeader("pubB", 9))
      .then(actRecvReply("pubB"))
      .then(actSendHeader("pubB", 10))
      .then(actSendEnd("pubB", 10))
      .then(actSendEnd("pubA", 9))
      .then(actForward(9))
      .then(actForward(10))
      .then(actVerifyOk(9))
      .then(actVerifyOk(10))
      .then(actPersistOk(9))
      .then(actPersistOk(10))
      .then(actRecvReply("pubA"))
      .then(actRecvReply("pubA"))
      .then(actRecvReply("pubB"))
      .then(actRecvReply("pubB"))
      .expect(not(NotSplitSuppliersSettled) and AllContractInvariants)
}
