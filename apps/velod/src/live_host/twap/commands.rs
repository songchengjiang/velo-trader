use super::*;

fn attempt_id() -> ClientOrderId {
    ClientOrderId::from(format!("TWAP-{}", UUID4::new()).as_str())
}

pub(super) fn check_position(
    side: OrderSide,
    qty: Decimal,
    position: Option<(OrderSide, Decimal)>,
) -> Result<(), CommandError> {
    let Some((direction, size)) = position else {
        return Err(CommandError::new(
            "no_open_position",
            "Reduce-only TWAP requires an open position",
        ));
    };
    if direction == side || qty > size {
        return Err(invalid(
            "Reduce-only TWAP must oppose the position and cannot exceed its size",
        ));
    }
    Ok(())
}

pub(super) fn check_quote(
    quote: QuoteTick,
    id: InstrumentId,
    now: u64,
    budget: Duration,
) -> Result<Duration, CommandError> {
    if quote.instrument_id != id
        || !quote.bid_price.is_positive()
        || quote.bid_price > quote.ask_price
        || quote.ts_event.as_u64() > now
    {
        return Err(CommandError::new(
            "quote_invalid",
            "Invalid TWAP reference quote",
        ));
    }
    quote_budget_remaining(&quote, now, budget)
        .filter(|left| !left.is_zero())
        .ok_or_else(|| CommandError::new("quote_stale", "TWAP reference quote expired"))
}

pub(super) fn plan_size(
    inst: &InstrumentAny,
    amount: Amount,
    quote: QuoteTick,
    side: OrderSide,
) -> Result<Decimal, CommandError> {
    let price = if side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let base = match amount {
        Amount::Base(n) => Some(n),
        Amount::QuoteUsd(n) => n.checked_div(price.as_decimal()),
        Amount::Percent(_) => None,
    }
    .filter(|n| *n > Decimal::ZERO)
    .ok_or_else(|| invalid("TWAP requires a positive quantity or USD amount"))?;
    let qty = inst
        .try_make_qty_from_decimal(base, Some(true))
        .map_err(invalid)?;
    let size = qty.as_decimal();
    if qty.is_zero()
        || (matches!(amount, Amount::Base(_)) && size != base)
        || inst.min_quantity().is_some_and(|min| qty < min)
        || inst.max_quantity().is_some_and(|max| qty > max)
    {
        return Err(invalid(
            "TWAP quantity must be on the instrument size grid and within its limits",
        ));
    }
    if size
        .checked_mul(price.as_decimal())
        .is_none_or(|n| n < Decimal::from(100))
    {
        return Err(invalid(
            "Native TWAP requires at least 100 USD after rounding to the quantity step",
        ));
    }
    Ok(size)
}

pub(super) fn proposed(
    quote: QuoteTick,
    request: VenueTwapRequest,
) -> Result<ProposedRiskOrder, CommandError> {
    // Reserve the whole schedule with the venue's 3% slice slippage allowance.
    // A TWAP has no fixed price for the full duration.
    let price = if request.side == OrderSide::Buy {
        quote.ask_price
    } else {
        quote.bid_price
    };
    let notional = price
        .as_decimal()
        .checked_mul(Decimal::new(103, 2))
        .and_then(|p| p.checked_mul(request.quantity))
        .ok_or_else(|| invalid("TWAP notional overflow"))?;
    Ok(ProposedRiskOrder {
        client_order_id: attempt_id(),
        instrument_id: quote.instrument_id,
        strategy_id: None,
        side: request.side,
        price,
        quantity: request.quantity,
        reduce_only: request.reduce_only,
        notional: Some(notional),
        is_resting_limit: false,
    })
}

impl LiveNodeContext {
    pub(super) fn external_reservation(
        &self,
        row: &VenueTwap,
        id: InstrumentId,
        quote: QuoteTick,
    ) -> Result<ProposedRiskOrder, CommandError> {
        let book = self.order_book_freshness(id, Some(quote));
        check_quote(
            quote,
            id,
            book.now_ns,
            self.execution
                .risk_gate
                .price_freshness_budget()
                .unwrap_or(Duration::from_secs(10)),
        )?;
        let request = VenueTwapRequest {
            side: row.side,
            quantity: row.quantity,
            minutes: row.minutes,
            randomize: row.randomize,
            reduce_only: row.reduce_only,
        };
        proposed(quote, request)
    }

    // A protective exit must not require proof of every active parent's
    // fills. On a held instrument, reserve the entire schedule immediately
    // from a fresh quote, without marking any fill covered. Ambiguity or
    // missing prices fall back to the normal blocked recovery path.
    fn reserve_before_exit(&self) {
        let Ok(_guard) = self.execution.reconcile_lock.try_lock() else {
            return;
        };
        if self.require_current_account().is_err() || self.is_nuke_in_progress() {
            return;
        }
        let mut book = self.execution.twaps.borrow_mut();
        if book.pending.is_some() || !book.conflicts.is_empty() {
            return;
        }
        let rows: Vec<_> = book.unclaimed_active().cloned().collect();
        for row in rows {
            let Ok(inst) = self.resolve_instrument(&row.coin) else {
                continue;
            };
            let id = inst.id();
            let net: Decimal = self
                .node
                .cache
                .borrow()
                .positions_open_refs(None, Some(&id), None, Some(&self.account_id), None)
                .iter()
                .map(|p| p.signed_decimal_qty())
                .sum();
            // A competing schedule already vetoes this exit. Leave it
            // unclaimed under the opening block until full recovery.
            if inst.raw_symbol().as_str() != row.coin
                || net.is_zero()
                || (row.executed_quantity < row.quantity
                    && (row.side == OrderSide::Sell) == net.is_sign_positive())
            {
                continue;
            }
            let Ok(order) = self
                .cached_quote(&inst)
                .and_then(|q| self.external_reservation(&row, id, q))
            else {
                continue;
            };
            self.execution.risk_gate.restore_native_reservation(&order);
            book.live.insert(
                row.twap_id,
                TwapHold::external(row, order, HoldSource::Observed),
            );
        }
    }

    // A new opening-only hold with no executable remainder cannot
    // consume exit capacity. Never waive a restored account reservation.
    pub(in crate::live_host) fn exhausted_observed_twap(&self, cid: ClientOrderId) -> bool {
        let book = self.execution.twaps.borrow();
        book.live.iter().any(|(id, hold)| {
            hold.source == HoldSource::Observed
                && hold.order.client_order_id == cid
                && !book.conflicts.contains(id)
                && book.progress.get(id).is_some_and(|p| {
                    let row = &p.highest;
                    row.is_active() && hold.matches(row) && row.executed_quantity == row.quantity
                })
        })
    }

    // Native schedules are absent from the ordinary open-order endpoint.
    // Check for an external exit that arrived since the last account sync.
    pub(in crate::live_host) async fn unverified_close_twaps(
        &self,
    ) -> Result<HashSet<(String, OrderSide)>, CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Ok(HashSet::new());
        }
        self.twap_history(true).await?;
        // A close can be the very first reader, even when the account is
        // flat. Resolve a newly discovered hold through the normal account
        // snapshot before sizing exits. A terminal observation by itself
        // cannot remove a previously restored hold from close capacity.
        let reconcile = {
            let book = self.execution.twaps.borrow();
            book.live.iter().any(|(id, hold)| {
                hold.source != HoldSource::Local
                    && book
                        .progress
                        .get(id)
                        .is_some_and(|p| !p.highest.is_active())
            })
        };
        if reconcile {
            self.request_twap_sync();
            self.reconcile_account_recovery_if_needed()
                .await
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        }
        let book = self.execution.twaps.borrow();
        if let Some(id) = book.conflicts.iter().next() {
            return Err(invalid(format!("Conflicting TWAP identity {id}")));
        }
        // History is bounded. Absence on a later read cannot revoke an
        // observed competing exit. Local holds are already sized by risk.
        let unverified = book
            .progress
            .values()
            .map(|p| &p.highest)
            .filter(|row| {
                row.is_active()
                    && row.executed_quantity < row.quantity
                    && !book.terminal.contains(&row.twap_id)
                    && !book
                        .live
                        .get(&row.twap_id)
                        .is_some_and(|h| h.source == HoldSource::Local && h.matches(row))
            })
            .map(|r| (r.coin.clone(), r.side))
            .collect();
        if book.has_uncovered_terminal() {
            drop(book);
            self.request_twap_sync();
        }
        Ok(unverified)
    }

    pub(in crate::live_host) fn local_reduce_twaps(
        &self,
        id: InstrumentId,
        side: OrderSide,
    ) -> HashMap<ClientOrderId, Decimal> {
        let book = self.execution.twaps.borrow();
        book.live
            .iter()
            .map(|(id, hold)| {
                (
                    hold,
                    book.progress.get(id).map_or(Decimal::ZERO, |p| p.covered),
                )
            })
            .chain(book.pending.iter().map(|p| (&p.hold, Decimal::ZERO)))
            .filter(|(h, _)| {
                h.source == HoldSource::Local
                    && h.order.instrument_id == id
                    && h.order.side == side
                    && h.order.reduce_only
            })
            // An observed slice still competes with other exits until the
            // corresponding position movement has been verified.
            .map(|(h, covered)| (h.order.client_order_id, h.order.quantity - covered))
            .collect()
    }

    pub(crate) fn twap_in_flight(&self) -> bool {
        self.execution.twaps.borrow().unconfirmed_count() != 0
    }

    pub(crate) fn cancel_pending_twap(&self, scope: Option<InstrumentId>) -> bool {
        self.execution.twaps.borrow_mut().mark_for_cancel(scope)
    }

    // Record the attempt before waiting for its receipt. The book is scoped
    // to one execution account. Only the recovery path consumes this evidence;
    // a manual cancel or a new emergency sweep is always independent.
    pub(crate) fn record_twap_sweep_attempt(&self, row: &VenueTwap, instrument: InstrumentId) {
        let mut book = self.execution.twaps.borrow_mut();
        if let Some(pending) = &book.pending
            && pending.cancel_on_ack
            && pending.hold.order.instrument_id == instrument
            // The submission can still be waiting for its ACK. Recovery
            // will independently enforce the final upper bound at binding.
            && pending.candidate(row, pending.unknown_ms.unwrap_or(u64::MAX))
        {
            let cid = pending.hold.order.client_order_id;
            book.pending_sweeps.insert((cid, row.twap_id));
        }
        // A later explicit sweep can reach the same plan while an older
        // recovery task is still waiting to cross the account lock.
        if book
            .live
            .get(&row.twap_id)
            .is_some_and(|hold| hold.order.instrument_id == instrument && hold.matches(row))
            && let Some(state @ RecoveryCancel::Queued(_)) =
                book.recovery_cancels.get_mut(&row.twap_id)
        {
            *state = RecoveryCancel::Attempted;
        }
    }

    fn require_live_twap(&self) -> Result<(), CommandError> {
        if !self.venue.live_execution_enabled || self.venue.adapter.is_none() {
            return Err(CommandError::new(
                "unsupported_venue",
                "Native TWAP requires a live Hyperliquid account",
            ));
        }
        Ok(())
    }

    pub(super) fn start_history_read(&self) -> HistoryRead<'_> {
        self.history_reader(false)
    }

    pub(super) fn history_reader(&self, query: bool) -> HistoryRead<'_> {
        let mut book = self.execution.twaps.borrow_mut();
        // Queries still fence pruning and exit authorization. For
        // reconciliation, evidence writes and failed/cancelled EvidenceRead
        // already advance observation. Starting a query adds no evidence.
        if query {
            book.query_readers += 1;
        } else {
            book.overlapping_reads += u64::from(book.readers != book.query_readers);
            book.observation += 1;
        }
        book.readers += 1;
        HistoryRead { ctx: self, query }
    }

    pub(super) async fn twap_history(&self, closing: bool) -> Result<Vec<VenueTwap>, CommandError> {
        let _reading = self.start_history_read();
        self.read_history(closing).await
    }

    pub(super) async fn read_history(&self, closing: bool) -> Result<Vec<VenueTwap>, CommandError> {
        self.require_live_twap()?;
        let history = venue_query(
            self.read_native_history(self.venue.require_adapter(self.primary_venue)?.as_ref()),
            "exchange_query_timeout",
            "TWAP history timed out",
        )
        .await?;
        self.record_twap_evidence(&history);
        if closing {
            self.reserve_before_exit();
        }
        self.guard_unclaimed_twaps();
        Ok(history)
    }

    // The recovery owner is the only publisher. Queries never contribute
    // evidence to the snapshot, even during cancellation or reconnect.
    pub(super) fn recovery_read(&self) -> Option<RecoveryRead> {
        let handle = self.venue.adapter.as_ref()?.execution_handle()?;
        let book = self.execution.twaps.borrow();
        if self.is_nuke_in_progress()
            || book.pending.is_some()
            || !book.conflicts.is_empty()
            || book.invalid_window.is_some()
        {
            return None;
        }
        Some(RecoveryRead {
            generation: crate::nuke_manager::AccountGeneration::capture(self),
            private: handle.gates.private_revision(),
            activity: handle.gates.twap_revision(),
            execution: self.execution.execution_revision.get(),
            failures: book.failed_reads,
            epoch: self.execution.nuke_state.nuke_epoch.get(),
            recovery: book.completed_recoveries,
            observation: book.observation,
        })
    }

    // The first read-only observer after a reconciliation can join a
    // verified partial through a new FIFO cut. A gap, update, zero-fill
    // or terminal always falls through to independent REST evidence.
    async fn committed_partial(&self, id: Option<u64>) -> Option<Vec<VenueTwap>> {
        let id = id?;
        let proof = self.execution.twaps.borrow_mut().active_read.take()?;
        let current = || {
            let book = self.execution.twaps.borrow();
            !self.is_nuke_in_progress()
                && book.published_generation.current(self).is_ok()
                && book.pending.is_none()
                && book.invalid_window.is_none()
                && book.conflicts.is_empty()
                && book.awaiting_terminal.is_empty()
                && book.recovery_cancels.is_empty()
                && proof.ids.contains(&id)
                && book.live.contains_key(&id)
                && book.observation == proof.observation
                && proof.execution == self.execution.execution_revision.get()
                && proof.epoch == self.execution.nuke_state.nuke_epoch.get()
                && proof.at.elapsed() < Duration::from_secs(2)
                && Some(proof.stream) == self.twap_stream()
        };
        if !current() {
            return None;
        }
        let handle = self.venue.adapter.as_ref()?.execution_handle()?;
        tokio::time::timeout_at(
            proof.at + Duration::from_secs(2),
            handle
                .ws_client
                .mirror_barrier_read(&handle.account_address, &Default::default()),
        )
        .await
        .ok()?
        .ok()?;
        if !current() {
            return None;
        }
        let book = self.execution.twaps.borrow();
        let p = book.progress.get(&id)?;
        (p.highest.is_active()
            && !p.highest.executed_quantity.is_zero()
            && !p.needs_verification()
            && p.complete_children())
        .then(|| vec![p.highest.clone()])
    }

    async fn join_snapshot(&self, id: u64) -> Option<Vec<VenueTwap>> {
        let key = self.recovery_read()?;
        let handle = self.venue.adapter.as_ref()?.execution_handle()?;
        let mut connection = handle.gates.connection.subscribe();
        let mut recovery = handle.gates.recovery.subscribe();
        let mut nuke = self.execution.nuke_state.subscribe();
        let published = {
            let book = self.execution.twaps.borrow();
            let reconnect = connection.borrow().generation != 0
                && book.published_generation != key.generation
                && book.live.contains_key(&id);
            if let Some((observed, rows)) = &book.recovery_query {
                if !reconnect || *observed != key {
                    return None;
                }
                return Some(vec![rows.get(&id)?.clone()]);
            }
            if !book.snapshot_in_flight
                && !reconnect
                && !(book.awaiting_terminal.contains_key(&id)
                    && self.execution.risk_gate.reconcile_pending())
            {
                return None;
            }
            book.recovery_progress.clone()
        };
        // No read guard or lock while waiting. A pre-replay gate check
        // may finish before the first actual snapshot of this generation.
        let generation = connection.borrow().generation;
        let replay = recovery.borrow().generation;
        tokio::select! {
            _ = nuke.changed() => return None,
            _ = connection.wait_for(|state| state.generation != generation) => return None,
            _ = recovery.wait_for(|state| state.generation != replay) => return None,
            ready = tokio::time::timeout(super::super::VENUE_QUERY_TIMEOUT, published.notified()) => ready.ok()?,
        }
        let current = self.recovery_read()?;
        let book = self.execution.twaps.borrow();
        let (observed, rows) = book.recovery_query.as_ref()?;
        if key.generation != current.generation
            || key.epoch != current.epoch
            || current != *observed
        {
            return None;
        }
        Some(vec![rows.get(&id)?.clone()])
    }

    async fn shared_twap_progress(&self) -> Result<Vec<VenueTwap>, CommandError> {
        let generation = (
            self.venue
                .connection_gate
                .as_ref()
                .map(|g| g.state().generation),
            self.venue
                .recovery_gate
                .as_ref()
                .map(|g| g.state().generation),
            self.execution.nuke_state.nuke_epoch.get(),
        );
        // Only the leader owns a strong reference. Cancellation closes
        // every receiver without caching a result or leaving a stuck flight.
        let follower = self
            .execution
            .twaps
            .borrow()
            .query_flight
            .upgrade()
            .filter(|f| f.generation == generation)
            .map(|f| f.result.subscribe());
        if let Some(mut rx) = follower {
            rx.changed()
                .await
                .map_err(|_| invalid("Concurrent TWAP query cancelled"))?;
            return rx
                .borrow_and_update()
                .clone()
                .expect("leader published result");
        }
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let flight = Rc::new(QueryFlight {
            generation,
            result: tokio::sync::watch::channel(None).0,
        });
        self.execution.twaps.borrow_mut().query_flight = Rc::downgrade(&flight);
        let _reading = self.history_reader(true);
        let result = venue_query(
            Box::pin(self.read_twap_progress(adapter.as_ref(), true)),
            "exchange_query_timeout",
            "TWAP progress query timed out",
        )
        .await;
        if let Ok(history) = &result {
            self.notify_query_progress(history);
        }
        if flight.result.receiver_count() > 0 {
            flight.result.send_replace(Some(result.clone()));
        }
        result
    }

    pub(in crate::live_host) async fn query_twaps(
        &self,
        instrument: Option<&InstrumentAny>,
        id: Option<u64>,
    ) -> Result<Vec<TwapHistoryEntry>, CommandError> {
        if id == Some(0) {
            return Err(invalid("TWAP ID must be positive"));
        }
        self.require_live_twap()?;
        let history = if let Some(id) = id
            && let Some(rows) = Box::pin(self.join_snapshot(id)).await
        {
            rows
        } else if let Some(rows) = self.committed_partial(id).await {
            rows
        } else {
            self.shared_twap_progress().await?
        };
        Ok(history
            .into_iter()
            .filter(|r| {
                id.is_none_or(|id| id == r.twap_id)
                    && instrument.is_none_or(|i| i.raw_symbol().as_str() == r.coin)
            })
            .take(50)
            .map(|r| TwapHistoryEntry {
                twap_id: r.twap_id,
                coin: r.coin,
                status: r.status,
                side: if r.side == OrderSide::Buy {
                    Side::Buy
                } else {
                    Side::Sell
                },
                size: r.quantity,
                executed_size: r.executed_quantity,
                executed_notional: r.executed_notional,
                minutes: r.minutes,
                randomize: r.randomize,
                reduce_only: r.reduce_only,
                ts_ms: r.updated_at_ms,
            })
            .collect())
    }

    pub(in crate::live_host) async fn execute_twap(
        &self,
        cmd: &TwapCmd,
        inst: &InstrumentAny,
    ) -> Result<ExchangeResult, CommandError> {
        self.require_live_twap()?;
        match cmd {
            TwapCmd::Buy(args) => self.place_twap(inst, Side::Buy, args).await,
            TwapCmd::Sell(args) => self.place_twap(inst, Side::Sell, args).await,
            TwapCmd::Cancel { twap_id, .. } => self.cancel_twap(inst, *twap_id).await,
        }
    }

    pub(super) fn admit_twap(
        &self,
        quote: QuoteTick,
        request: VenueTwapRequest,
        book: &velo_engine_core::risk_guard::OrderBookFreshness,
    ) -> Result<ProposedRiskOrder, CommandError> {
        let risk = proposed(quote, request)?;
        let check = OpeningPriceCheck {
            instrument_id: risk.instrument_id,
            side: risk.side,
            quantity: request.quantity,
            reduce_only: request.reduce_only,
            worst_exec_price: risk.price.as_decimal()
                * Decimal::new(
                    if request.side == OrderSide::Buy {
                        103
                    } else {
                        97
                    },
                    2,
                ),
        };
        self.execution.risk_gate.admit_with_price_guard(
            std::slice::from_ref(&risk),
            &[check],
            Some(book),
            1,
        )?;
        Ok(risk)
    }

    fn require_no_pending_twap(&self) -> Result<(), CommandError> {
        if let Some(pending) = &self.execution.twaps.borrow().pending {
            let reason = if pending.candidates.len() > 1 {
                "Multiple venue plans match this request and its identity remains ambiguous."
            } else {
                "Unconfirmed TWAP submission."
            };
            return Err(CommandError::new(
                "twap_unconfirmed",
                format!("{reason} Check query twap and positions. Do not resubmit automatically."),
            ));
        }
        Ok(())
    }

    pub(super) fn submission_basis(
        &self,
        id: InstrumentId,
        coin: &str,
        net: Decimal,
        owner: Option<ReductionOwner>,
        at_ms: u64,
    ) -> Result<PositionBasis, CommandError> {
        let book = self.execution.twaps.borrow();
        let mut children = SliceLedger::default();
        let basis = book.position_basis.get(coin);
        let mut ordinary = self
            .collect_ordinary(id, None, coin, basis.and_then(|b| b.ordinary.cold.as_ref()))
            .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        let folded = basis.and_then(PositionBasis::folded_anchor);
        let prior = basis.and_then(|b| b.local.as_ref()).or(folded.as_ref());
        // Re-anchor only after the fresh history and opening gate have
        // ruled out unverified changes. Concurrent plans must retain the
        // original reduction proof, including already applied repairs.
        let owner = if book.live.values().any(|h| h.order.instrument_id == id) {
            basis.and_then(|b| b.owner.clone())
        } else {
            owner
        };
        let mut submissions = prior
            .filter(|_| {
                folded.is_none()
                    || book
                        .progress
                        .values()
                        .any(|p| !p.archived && p.highest.coin == coin)
            })
            .map(|b| b.submissions.clone())
            .unwrap_or_default();
        submissions.push(Submission {
            at_ms,
            net,
            cuts: prior.map_or(0, |b| b.intervals.len()),
            ordinary_tip: ordinary.tip(net),
        });
        let mut local = LocalBoundary {
            submissions,
            intervals: prior.map(|b| b.intervals.clone()).unwrap_or_default(),
            earlier: book
                .live
                .iter()
                .filter(|(_, h)| h.order.instrument_id == id)
                .map(|(id, _)| *id)
                .collect(),
        };
        for progress in book
            .progress
            .values()
            .filter(|p| !p.archived && p.highest.coin == coin)
        {
            local.earlier.insert(progress.highest.twap_id);
            children
                .add(&progress.highest, prior)
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        }
        children
            .check_archive(&book, coin, &mut ordinary)
            .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        let replay = children
            .verify(coin, &mut ordinary, prior)
            .map_err(|e| CommandError::new("recovery_in_progress", e))?;
        // A fresh submission can separate two replay segments only after
        // the last archived endpoint has been linked to this opening.
        // An unexplained cache quantity must never reset the account path.
        if let Some(basis) = basis
            && ordinary.archived_through.is_some()
            && local.earlier.is_empty()
            && local.submissions.len() == 1
        {
            let change = basis
                .ordinary_delta(&ordinary)
                .map_err(|e| CommandError::new("recovery_in_progress", e))?;
            if basis.net + change != net || replay.is_some_and(|path| path.net != net) {
                return Err(CommandError::new(
                    "recovery_in_progress",
                    format!("TWAP fill gap on {coin} before submission at net {net}"),
                ));
            }
            ordinary.verified_opening = Some((at_ms, net));
            ordinary.after_opening = 0;
        }
        Ok(PositionBasis {
            folded: None,
            net,
            local: Some(local),
            ordinary,
            owner,
        })
    }

    async fn place_twap(
        &self,
        inst: &InstrumentAny,
        side: Side,
        args: &TwapArgs,
    ) -> Result<ExchangeResult, CommandError> {
        self.check_dex_scope(inst, !args.reduce_only)?;
        if !(TWAP_MIN_MINUTES..=TWAP_MAX_MINUTES).contains(&args.minutes) {
            return Err(invalid("TWAP duration must be 5 to 10080 whole minutes"));
        }
        // Report the unresolved original attempt even when that same
        // ambiguity is keeping the general opening gate closed.
        self.require_no_pending_twap()?;
        self.require_current_account()?;
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        let handle = adapter.execution_handle().ok_or_else(|| {
            CommandError::new("execution_unavailable", "Missing TWAP execution connection")
        })?;
        let quote = self.query_venue_quote(inst).await?;
        // Serialize admission and binding with account snapshots. Never hold a
        // Cache or TWAP book borrow across the exchange acknowledgement.
        let _lock = self.execution.reconcile_lock.lock().await;
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        self.require_no_pending_twap()?;
        let history = self.twap_history(false).await?;
        self.request_sync_if_changed(&history);
        let before = {
            let book = self.execution.twaps.borrow();
            book.progress
                .keys()
                .chain(book.live.keys())
                .copied()
                .collect()
        };
        self.require_current_account()?;
        if self.is_nuke_in_progress() {
            return Err(CommandError::new(
                "nuke_in_progress",
                "Emergency stop in progress",
            ));
        }
        let book = self.order_book_freshness(inst.id(), Some(quote));
        let remaining = check_quote(
            quote,
            inst.id(),
            book.now_ns,
            self.execution
                .risk_gate
                .price_freshness_budget()
                .unwrap_or(Duration::from_secs(10)),
        )?;
        let deadline = Instant::now() + remaining;
        let size = plan_size(
            inst,
            args.amount,
            quote,
            velo_strategy_step::to_order_side(side),
        )?;
        if args.reduce_only {
            check_position(
                velo_strategy_step::to_order_side(side),
                size,
                self.sizing_inputs(inst, false, true)?.position,
            )?;
        }
        let request = VenueTwapRequest {
            side: velo_strategy_step::to_order_side(side),
            quantity: size,
            reduce_only: args.reduce_only,
            minutes: args.minutes,
            randomize: args.randomize,
        };
        let guard = handle
            .gates
            .acquire_order_guard(!args.reduce_only)
            .and_then(|guard| guard.with_pre_send_deadline(deadline, OrderDenial::QuoteStale))
            .map_err(|e| venue_err_to_cmd(e.into()))?;
        // Validate the baseline before reserving risk. The private stream
        // may already have advanced by the time the ACK arrives.
        let basis = {
            let cache = self.node.cache.borrow();
            let positions = cache.positions_open_refs(
                None,
                Some(&inst.id()),
                None,
                Some(&self.account_id),
                None,
            );
            let net = positions.iter().map(|p| p.signed_decimal_qty()).sum();
            let owner = match positions.as_slice() {
                [p] if args.reduce_only
                    && velo_live_core::risk_supervisor::verified_position_owner(&cache, p) =>
                {
                    Some(ReductionOwner {
                        retired: HashSet::new(),
                        pid: p.id,
                        opening: p.opening_order_id,
                        since_ns: get_atomic_clock_realtime().get_time_ns().as_u64(),
                        adjustment: Decimal::ZERO,
                        last_repair: None,
                    })
                }
                _ => None,
            };
            self.submission_basis(
                inst.id(),
                inst.raw_symbol().as_str(),
                net,
                owner,
                get_atomic_clock_realtime().get_time_ms(),
            )?
        };
        let risk = self.admit_twap(quote, request, &book)?;
        let cid = risk.client_order_id;
        self.execution
            .twaps
            .borrow_mut()
            .position_basis
            .insert(inst.raw_symbol().to_string(), basis);
        self.execution.twaps.borrow().state_changed.notify_one();
        self.execution.twaps.borrow_mut().pending = Some(PendingTwap {
            hold: TwapHold {
                order: risk,
                coin: inst.raw_symbol().to_string(),
                minutes: args.minutes,
                randomize: args.randomize,
                start_window: None,
                last: None,
                source: HoldSource::Local,
            },
            before,
            submitted_ms: get_atomic_clock_realtime().get_time_ms(),
            candidates: HashSet::new(),
            pre_ack_conflicts: HashSet::new(),
            unknown_ms: None,
            cancel_on_ack: false,
        });
        let audit = |action: &str, id| {
            self.execution
                .audit_log
                .record(AuditRecord::now(AuditEvent::NativeTwap {
                    action: action.to_owned(),
                    attempt_id: Some(cid.to_string()),
                    twap_id: id,
                    instrument_id: inst.id().to_string(),
                    side: side.to_string(),
                    qty: size.to_string(),
                    minutes: args.minutes,
                    randomize: args.randomize,
                    reduce_only: args.reduce_only,
                }))
        };
        audit("submit", None);
        let result = adapter.submit_twap(inst, request, guard).await;
        let ack_ms = get_atomic_clock_realtime().get_time_ms();
        let unknown = matches!(result, Err(VenueError::OutcomeUnknown { .. }));
        self.execution
            .twaps
            .borrow_mut()
            .finish_submission(unknown.then_some(ack_ms));
        let id = match result {
            Ok(id) => id,
            Err(err) => {
                if unknown {
                    audit("unknown", None);
                    self.request_twap_sync();
                } else {
                    self.execution.twaps.borrow_mut().pending = None;
                    self.execution.risk_gate.release(&cid);
                    audit("rejected", None);
                }
                return Err(venue_err_to_cmd(err));
            }
        };
        let canceled_during_submission = {
            let mut book = self.execution.twaps.borrow_mut();
            let pending = book.pending.take().expect("serialized TWAP");
            if book.possibly_evicted(id)
                || book.live.contains_key(&id)
                || book.terminal.contains(&id)
                || pending.before.contains(&id)
            {
                book.pending = Some(pending);
                drop(book);
                audit("conflicting_ack", Some(id));
                self.request_twap_sync();
                return Err(CommandError::new(
                    "twap_unconfirmed",
                    "Venue returned an already known TWAP ID",
                ));
            }
            let canceled = pending.cancel_on_ack;
            book.bind_ack(id, pending, ack_ms);
            book.state_changed.notify_one();
            if book.conflicts.contains(&id) {
                drop(book);
                self.block_twap_conflict();
            }
            canceled
        };
        audit("accepted", Some(id));
        // The emergency sweep may predate the first visible history row, or
        // may even have finished by the time this acknowledgement arrives.
        if canceled_during_submission {
            let result = adapter.cancel_twap(inst, id).await;
            self.request_twap_sync();
            let outcome = if result.is_ok() {
                "cancel acknowledged"
            } else {
                "cancel unconfirmed"
            };
            audit(outcome, Some(id));
            return Err(CommandError::new(
                "twap_interrupted",
                format!(
                    "TWAP {id} was accepted during an emergency stop ({outcome}). Check query twap {id} and positions."
                ),
            ));
        }
        Ok(ExchangeResult::TwapPlaced(TwapPlaced {
            twap_id: id,
            instrument: inst.id().to_string(),
            side,
            size,
            minutes: args.minutes,
            randomize: args.randomize,
            reduce_only: args.reduce_only,
        }))
    }

    // The sweep may already have halted before recovery sees this ID. Cross
    // the commit barrier and recheck ownership and evidence at dispatch, but
    // never hold the account permit, cache or book across the venue request.
    pub(super) async fn cancel_recovered_twap(
        &self,
        id: u64,
        pending: &PendingTwap,
    ) -> &'static str {
        let (instrument, adapter) = {
            let _guard = self.execution.reconcile_lock.lock().await;
            let mut book = self.execution.twaps.borrow_mut();
            match book.recovery_cancels.get_mut(&id) {
                None => return "recovery_cancel_retired",
                Some(RecoveryCancel::Withheld) => return "recovery_cancel_withheld",
                Some(RecoveryCancel::Attempted) => return "recovery_cancel_already_attempted",
                Some(state @ RecoveryCancel::Queued(_)) => *state = RecoveryCancel::Withheld,
            }
            let (Some(hold), Some(until)) = (book.live.get(&id), pending.unknown_ms) else {
                return "recovery_cancel_withheld";
            };
            // Another reader may have discovered a second candidate since
            // the commit. A later omission cannot make that evidence unique.
            if hold.source != HoldSource::Local
                || hold.order.client_order_id != pending.hold.order.client_order_id
                || book
                    .progress
                    .iter()
                    .any(|(&other, plan)| other != id && pending.candidate(&plan.highest, until))
                || book.invalid_window.is_some()
                || !book.conflicts.is_empty()
                || !book.progress.get(&id).is_some_and(|plan| {
                    !plan.contradictory && plan.highest.is_active() && hold.matches(&plan.highest)
                })
            {
                return "recovery_cancel_withheld";
            }
            let Some(inst) = self
                .node
                .cache
                .borrow()
                .instrument(&hold.order.instrument_id)
                .filter(|inst| inst.raw_symbol().as_str() == hold.coin)
                .cloned()
            else {
                return "recovery_cancel_unavailable";
            };
            let Some(adapter) = &self.venue.adapter else {
                return "recovery_cancel_unavailable";
            };
            book.recovery_cancels.insert(id, RecoveryCancel::Attempted);
            (inst, adapter)
        };
        let result = tokio::time::timeout(
            crate::live_host::VENUE_QUERY_TIMEOUT,
            adapter.cancel_twap(&instrument, id),
        )
        .await;
        // Late ACKs cannot recreate a retired hold or certify a cancellation.
        if self
            .execution
            .twaps
            .borrow()
            .recovery_cancels
            .contains_key(&id)
            && !self.is_nuke_in_progress()
        {
            self.request_twap_sync();
        }
        match result {
            Ok(Ok(())) => "recovery_cancel_acknowledged",
            Ok(Err(VenueError::OutcomeUnknown { .. })) => "recovery_cancel_unconfirmed",
            Ok(Err(_)) => "recovery_cancel_failed",
            Err(_) => "recovery_cancel_timeout",
        }
    }

    async fn cancel_twap(
        &self,
        inst: &InstrumentAny,
        id: u64,
    ) -> Result<ExchangeResult, CommandError> {
        if id == 0 {
            return Err(invalid("TWAP ID must be positive"));
        }
        let local = self
            .execution
            .twaps
            .borrow()
            .live
            .get(&id)
            .map(|hold| hold.order.instrument_id);
        let matches_market = if let Some(instrument) = local {
            instrument == inst.id()
        } else {
            let history = self.twap_history(false).await?;
            self.request_sync_if_changed(&history);
            let row = history.iter().find(|r| r.twap_id == id).ok_or_else(|| {
                CommandError::new("twap_not_found", "TWAP ID not found on this account")
            })?;
            if !row.is_active() {
                return Err(CommandError::new(
                    "twap_terminal",
                    "The TWAP has already ended",
                ));
            }
            row.coin == inst.raw_symbol().as_str()
        };
        if !matches_market {
            return Err(CommandError::new(
                "instrument_mismatch",
                "TWAP belongs to another instrument",
            ));
        }
        self.execution.risk_gate.admit_cancel(1)?;
        let adapter = self.venue.require_adapter(self.primary_venue)?;
        // The private feed and action receipt are independent. Arm before
        // either can arrive, but only an ACK installs the terminal fence.
        let watch = adapter
            .execution_handle()
            .ok_or_else(|| invalid("Missing execution client"))?
            .gates
            .watch_twap_cancel(id);
        let outcome = adapter.cancel_twap(inst, id).await;
        // An ACK or a missing receipt leaves racing fills unverified.
        if matches!(outcome, Ok(()) | Err(VenueError::OutcomeUnknown { .. })) {
            if outcome.is_ok() {
                let mut book = self.execution.twaps.borrow_mut();
                // A directly acknowledged opening can already have a child
                // in flight while both summaries still report zero.
                if book.live.get(&id).is_some_and(|hold| {
                    (hold.start_window.is_some() && !hold.order.reduce_only)
                        || book
                            .progress
                            .get(&id)
                            .is_some_and(|p| !p.highest.executed_quantity.is_zero())
                }) {
                    book.awaiting_terminal.insert(id, watch);
                }
            }
            self.request_twap_sync();
        }
        outcome.map_err(venue_err_to_cmd)?;
        self.execution
            .audit_log
            .record(AuditRecord::now(AuditEvent::NativeTwapCancel {
                instrument_id: inst.id().to_string(),
                twap_id: id,
            }));
        Ok(ExchangeResult::TwapCancel(TwapCancel {
            twap_id: id,
            instrument: inst.id().to_string(),
        }))
    }

    pub(crate) fn tracked_twap_ids(&self, scope: Option<InstrumentId>) -> Vec<u64> {
        self.execution
            .twaps
            .borrow()
            .live
            .iter()
            .filter_map(|(id, hold)| {
                scope
                    .is_none_or(|s| s == hold.order.instrument_id)
                    .then_some(*id)
            })
            .collect()
    }
}
