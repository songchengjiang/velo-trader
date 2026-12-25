# User stream regression corpus

Reconstructed from the 2026-12-25 isolated-A diagnostics and incident report.
The logs provide the message lengths, parent, order and trade IDs, quantity,
entry price and three successive unrealized PnL values. They do not contain
raw private frames. The address and transaction hash are placeholders.
The three compact user messages intentionally have no trailing newline.

The clearinghouse sequence uses the repository account envelope and the
observed BTC position. Times are compressed to 50 ms. The collateral,
liquidation and margin inputs are synthetic. Each account value equals
the same 1000 USDC cash basis plus the observed unrealized PnL.

`unified_account_mark_drift_paired.json` reconstructs five distinct paired
marks from the 2026-12-25 ledger2 sample. BTC size, entry, position value,
unrealized PnL, account value, raw USD and spot USDC are observed values.
Ancillary margin, leverage, funding and hold fields use synthetic defaults.
No wallet, transaction, order or session identifiers are included.
