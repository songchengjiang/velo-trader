use std::io;

use super::VeloStrategyBridge;
use crate::{StrategyStepOutcome, TsExecutionDriver};
use velo_command::strategy_step::StrategyStepEnvelope;

impl VeloStrategyBridge {
    /// Run one owned frame after the host has fixed its visible state. The
    /// future borrows only the driver, never the actor or its native cache.
    pub async fn step(
        driver: &mut impl TsExecutionDriver,
        frame: StrategyStepEnvelope,
    ) -> io::Result<StrategyStepOutcome> {
        let expected = frame.stamp;
        let outcome = driver.step(frame).await?;
        if outcome.stamp != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Strategy response stamp does not match its input frame",
            ));
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_command::{
        strategy::StrategyTrade,
        strategy_step::{StepBatch, StepStamp, StrategyTradeAction},
    };

    const STAMP: StepStamp = StepStamp {
        run_id: 2,
        generation: 3,
        seq: 4,
        ts_ns: 5_000_000,
        param_version: 6,
        state_version: 7,
    };

    fn frame() -> StrategyStepEnvelope {
        StrategyStepEnvelope {
            stamp: STAMP,
            request: StepBatch {
                timer_now_ms: Some(5),
                ..StepBatch::default()
            },
        }
    }

    // A driver needs no knowledge of which host produced this frame.
    struct Probe(Option<io::Result<StepStamp>>);

    impl TsExecutionDriver for Probe {
        async fn step(&mut self, frame: StrategyStepEnvelope) -> io::Result<StrategyStepOutcome> {
            assert_eq!(frame.stamp, STAMP);
            assert_eq!(frame.request.timer_now_ms, Some(5));
            Ok(StrategyStepOutcome {
                stamp: self.0.take().expect("frame delivered more than once")?,
                actions: vec![StrategyTradeAction {
                    cloid: String::new(),
                    trade: StrategyTrade::CancelAllOwned {},
                }],
                logs: vec!["done".into()],
            })
        }
    }

    #[tokio::test]
    async fn only_the_exact_frame_can_return_actions_and_logs() {
        let mut driver = Probe(Some(Ok(STAMP)));
        let outcome = VeloStrategyBridge::step(&mut driver, frame())
            .await
            .unwrap();
        assert_eq!(outcome.stamp, STAMP);
        assert_eq!(outcome.actions.len(), 1);
        assert_eq!(outcome.logs, ["done"]);

        for wrong in [
            StepStamp { run_id: 1, ..STAMP },
            StepStamp {
                generation: 1,
                ..STAMP
            },
            StepStamp { seq: 1, ..STAMP },
            StepStamp { ts_ns: 1, ..STAMP },
            StepStamp {
                param_version: 1,
                ..STAMP
            },
            StepStamp {
                state_version: 1,
                ..STAMP
            },
        ] {
            let mut driver = Probe(Some(Ok(wrong)));
            let err = VeloStrategyBridge::step(&mut driver, frame())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[tokio::test]
    async fn driver_failure_propagates_without_retrying_the_step() {
        let mut driver = Probe(Some(Err(io::ErrorKind::BrokenPipe.into())));
        let err = VeloStrategyBridge::step(&mut driver, frame())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }
}
