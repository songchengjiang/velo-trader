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
