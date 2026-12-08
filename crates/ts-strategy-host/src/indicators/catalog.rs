use nautilus_indicators::{
    average::{
        MovingAverageType, ama::AdaptiveMovingAverage, dema::DoubleExponentialMovingAverage,
        ema::ExponentialMovingAverage, hma::HullMovingAverage, lr::LinearRegression,
        rma::WilderMovingAverage, sma::SimpleMovingAverage, vidya::VariableIndexDynamicAverage,
        vwap::VolumeWeightedAveragePrice, wma::WeightedMovingAverage, zscore::ZScore,
    },
    book::imbalance::BookImbalanceRatio,
    momentum::{
        amat::ArcherMovingAveragesTrends,
        aroon::AroonOscillator,
        bb::BollingerBands,
        bias::Bias,
        cci::CommodityChannelIndex,
        cmo::ChandeMomentumOscillator,
        dm::DirectionalMovement,
        ichimoku::IchimokuCloud,
        kvo::KlingerVolumeOscillator,
        macd::MovingAverageConvergenceDivergence,
        obv::OnBalanceVolume,
        pressure::Pressure,
        psl::PsychologicalLine,
        roc::{RateOfChange, RateOfChangeMode},
        rsi::RelativeStrengthIndex,
        stochastics::{Stochastics, StochasticsDMethod},
        swings::Swings,
        vhf::VerticalHorizontalFilter,
    },
    ratio::{efficiency_ratio::EfficiencyRatio, spread_analyzer::SpreadAnalyzer},
    volatility::{
        atr::AverageTrueRange, dc::DonchianChannel, fuzzy::FuzzyCandlesticks, kc::KeltnerChannel,
        kp::KeltnerPosition, rvi::RelativeVolatilityIndex, vpin::Vpin, vr::VolatilityRatio,
    },
};
use nautilus_model::{enums::PriceType, identifiers::InstrumentId};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use super::{InputKind, MAX_WINDOW, Native, RegisteredIndicator};

pub(super) struct Options(Map<String, Value>);

impl Options {
    pub(super) fn new(config: Value) -> Result<Self, String> {
        match config {
            Value::Object(fields) => Ok(Self(fields)),
            _ => Err("Indicator declaration must be an object".into()),
        }
    }

    pub(super) fn finish(self) -> Result<(), String> {
        if let Some(key) = self.0.keys().next() {
            return Err(format!("Unknown indicator option {key}"));
        }
        Ok(())
    }

    pub(super) fn required<T: DeserializeOwned>(&mut self, key: &str) -> Result<T, String> {
        self.optional(key)?
            .ok_or_else(|| format!("Missing indicator option {key}"))
    }

    pub(super) fn optional<T: DeserializeOwned>(&mut self, key: &str) -> Result<Option<T>, String> {
        self.0
            .remove(key)
            .map(|value| {
                serde_json::from_value(value)
                    .map_err(|error| format!("Invalid indicator option {key}: {error}"))
            })
            .transpose()
    }

    fn window(&mut self, key: &str) -> Result<usize, String> {
        validate_window(key, self.required(key)?)
    }

    fn optional_window(&mut self, key: &str) -> Result<Option<usize>, String> {
        self.optional(key)?
            .map(|value| validate_window(key, value))
            .transpose()
    }

    fn price_type(&mut self, input: InputKind) -> Result<Option<PriceType>, String> {
        let option = self.optional("priceType")?;
        if input == InputKind::Quote {
            let price_type = option.unwrap_or(PriceType::Mid);
            if !matches!(price_type, PriceType::Bid | PriceType::Ask | PriceType::Mid) {
                return Err("Quote indicators accept BID, ASK or MID priceType".into());
            }
            Ok(Some(price_type))
        } else {
            Ok(option)
        }
    }

    fn average(&mut self, key: &str) -> Result<Option<MovingAverageType>, String> {
        self.optional::<String>(key)?
            .map(|value| {
                value
                    .parse()
                    .map_err(|_| format!("Invalid indicator option {key}: {value}"))
            })
            .transpose()
    }
}

fn validate_window(key: &str, value: usize) -> Result<usize, String> {
    if (1..=MAX_WINDOW).contains(&value) {
        Ok(value)
    } else {
        Err(format!(
            "Indicator option {key} must be between 1 and {MAX_WINDOW}"
        ))
    }
}

macro_rules! snapshot {
    ($indicator:expr; $($field:ident),+ $(,)?) => {
        Box::new(Native {
            indicator: $indicator,
            output: |native| json!({ $((stringify!($field)): native.$field),+ }),
        })
    };
}

pub(super) fn build(
    kind: &str,
    input: InputKind,
    instrument: InstrumentId,
    options: &mut Options,
) -> Result<Box<dyn RegisteredIndicator>, String> {
    let supported = match kind {
        "ama" | "dema" | "ema" | "hma" | "rma" | "sma" | "vidya" | "wma" | "zscore" | "aroon"
        | "bb" | "macd" | "rsi" | "efficiency_ratio" => {
            matches!(input, InputKind::Quote | InputKind::Trade | InputKind::Bar)
        }
        "vpin" => matches!(input, InputKind::Trade | InputKind::Bar),
        "spread_analyzer" => input == InputKind::Quote,
        "imbalance" => input == InputKind::BookDeltas,
        _ => input == InputKind::Bar,
    };
    if !supported {
        return Err(format!(
            "{kind} does not support the selected indicator input"
        ));
    }

    let indicator: Box<dyn RegisteredIndicator> = match kind {
        "ama" => snapshot!(AdaptiveMovingAverage::new(
            options.window("periodEfficiencyRatio")?,
            options.window("periodFast")?,
            options.window("periodSlow")?,
            options.price_type(input)?,
        ); value, count),
        "dema" => snapshot!(DoubleExponentialMovingAverage::new(
            options.window("period")?, options.price_type(input)?,
        ); value, count),
        "ema" => snapshot!(ExponentialMovingAverage::new_checked(
            options.window("period")?, options.price_type(input)?,
        ).map_err(|error| error.to_string())?; value, count, alpha),
        "hma" => snapshot!(HullMovingAverage::new_checked(
            options.window("period")?, options.price_type(input)?,
        ).map_err(|error| error.to_string())?; value, count),
        "lr" => snapshot!(LinearRegression::new(options.window("period")?);
            value, slope, intercept, degree, cfo, r2),
        "rma" => snapshot!(WilderMovingAverage::new_checked(
            options.window("period")?, options.price_type(input)?,
        ).map_err(|error| error.to_string())?; value, count, alpha),
        "sma" => snapshot!(SimpleMovingAverage::new_checked(
            options.window("period")?, options.price_type(input)?,
        ).map_err(|error| error.to_string())?; value, count),
        "vidya" => {
            let period = options.window("period")?;
            snapshot!(VariableIndexDynamicAverage::new_with_cmo_period(
                period,
                options.optional_window("cmoPeriod")?.unwrap_or(period),
                options.price_type(input)?,
                options.average("cmoMaType")?,
            ); value, count, alpha, cmo_pct)
        }
        "vwap" => snapshot!(VolumeWeightedAveragePrice::new(); value),
        "wma" => {
            let period = options.window("period")?;
            let price_type = options.price_type(input)?;
            let indicator = match options.optional("weights")? {
                Some(weights) => {
                    WeightedMovingAverage::with_weights_checked(period, weights, price_type)
                }
                None => WeightedMovingAverage::new_checked(period, price_type),
            }
            .map_err(|error| error.to_string())?;
            snapshot!(indicator; value)
        }
        "zscore" => snapshot!(ZScore::new_checked(
            options.window("period")?, options.price_type(input)?,
        ).map_err(|error| error.to_string())?; value, mean, std, count),
        "imbalance" => snapshot!(BookImbalanceRatio::new(); value, count),
        "amat" => snapshot!(ArcherMovingAveragesTrends::new(
            options.window("fastPeriod")?,
            options.window("slowPeriod")?,
            options.window("signalPeriod")?,
            options.average("maType")?,
        ); long_run, short_run),
        "aroon" => snapshot!(AroonOscillator::new(options.window("period")?);
            value, aroon_up, aroon_down, count),
        "bb" => snapshot!(BollingerBands::new(
            options.window("period")?, options.required("k")?, options.average("maType")?,
        ); upper, middle, lower, stddev),
        "bias" => snapshot!(Bias::new(options.window("period")?, options.average("maType")?);
            value, count),
        "cci" => snapshot!(CommodityChannelIndex::new(
            options.window("period")?, options.required("scalar")?, options.average("maType")?,
        ); value),
        "cmo" => snapshot!(ChandeMomentumOscillator::new(
            options.window("period")?, options.average("maType")?,
        ); value, count),
        "dm" => snapshot!(DirectionalMovement::new(options.window("period")?); pos, neg),
        "ichimoku" => snapshot!(IchimokuCloud::new(
            options.window("tenkanPeriod")?,
            options.window("kijunPeriod")?,
            options.window("senkouPeriod")?,
            options.window("displacement")?,
        ); tenkan_sen, kijun_sen, senkou_span_a, senkou_span_b, chikou_span, has_tenkan, has_kijun,
            has_senkou_a, has_senkou_b, has_chikou, count),
        "kvo" => snapshot!(KlingerVolumeOscillator::new(
            options.window("fastPeriod")?, options.window("slowPeriod")?, options.average("maType")?,
        ); value),
        "macd" => snapshot!(MovingAverageConvergenceDivergence::new(
            options.window("fastPeriod")?,
            options.window("slowPeriod")?,
            options.optional_window("signalPeriod")?,
            options.average("maType")?,
            options.price_type(input)?,
        ); value, signal, histogram, count),
        "obv" => snapshot!(OnBalanceVolume::new(); value),
        "pressure" => snapshot!(Pressure::new(
            options.window("period")?, options.average("maType")?, options.optional("atrFloor")?,
        ); value, value_cumulative),
        "psl" => {
            snapshot!(PsychologicalLine::new(options.window("period")?, options.average("maType")?);
            value)
        }
        "roc" => snapshot!(rate_of_change(options)?; value),
        "rsi" => snapshot!(RelativeStrengthIndex::new(
            options.window("period")?, options.average("maType")?,
        ); value, count),
        "stochastics" => snapshot!(stochastics(options)?; value_k, value_d),
        "swings" => snapshot!(Swings::new(options.window("period")?);
            direction, changed, high_datetime, low_datetime, high_price, low_price, length,
            duration, since_high, since_low),
        "vhf" => snapshot!(VerticalHorizontalFilter::new(
            options.window("period")?, options.average("maType")?,
        ); value),
        "efficiency_ratio" => snapshot!(EfficiencyRatio::new(
            options.window("period")?, options.price_type(input)?,
        ); value),
        "spread_analyzer" => {
            snapshot!(SpreadAnalyzer::new(options.window("capacity")?, instrument);
            current, average)
        }
        "atr" => snapshot!(AverageTrueRange::new(
            options.window("period")?,
            options.average("maType")?,
            options.optional("usePrevious")?,
            options.optional("valueFloor")?,
        ); value, count),
        "dc" => snapshot!(DonchianChannel::new(options.window("period")?); upper, middle, lower),
        "fuzzy" => Box::new(Native {
            indicator: FuzzyCandlesticks::new(
                options.window("period")?,
                options.required("threshold1")?,
                options.required("threshold2")?,
                options.required("threshold3")?,
                options.required("threshold4")?,
            ),
            output: |native| {
                json!({
                    "vector": native.vector,
                    "value": {
                        "direction": native.value.direction.to_string(),
                        "size": native.value.size.to_string(),
                        "body_size": native.value.body_size.to_string(),
                        "upper_wick_size": native.value.upper_wick_size.to_string(),
                        "lower_wick_size": native.value.lower_wick_size.to_string(),
                    }
                })
            },
        }),
        "kc" => snapshot!(KeltnerChannel::new(
            options.window("period")?,
            options.required("kMultiplier")?,
            options.optional_window("atrPeriod")?,
            options.average("maType")?,
            options.average("maTypeAtr")?,
            options.optional("usePrevious")?,
            options.optional("atrFloor")?,
        ); upper, middle, lower),
        "kp" => snapshot!(KeltnerPosition::new(
            options.window("period")?,
            options.required("kMultiplier")?,
            options.average("maType")?,
            options.average("maTypeAtr")?,
            options.optional("usePrevious")?,
            options.optional("atrFloor")?,
        ); value),
        "rvi" => snapshot!(RelativeVolatilityIndex::new(
            options.window("period")?, options.optional("scalar")?, options.average("maType")?,
        ); value),
        "vpin" => snapshot!(Vpin::new(
            options.required("bucketVolume")?, options.window("window")?, options.optional_window("sigmaWindow")?,
        ); value, count),
        "vr" => snapshot!(VolatilityRatio::new(options.window("period")?); value, count),
        _ => return Err(format!("Unknown native indicator {kind}")),
    };
    Ok(indicator)
}

fn rate_of_change(options: &mut Options) -> Result<RateOfChange, String> {
    let period = options.window("period")?;
    let mode: Option<String> = options.optional("mode")?;
    let use_log = options.optional("useLog")?;
    if let Some(mode) = mode {
        if use_log.is_some() {
            return Err("Rate of change accepts mode or useLog".into());
        }
        let mode = match mode.as_str() {
            "PERCENTAGE" => RateOfChangeMode::Percentage,
            "FRACTION" => RateOfChangeMode::Fraction,
            "RATIO" => RateOfChangeMode::Ratio,
            "RATIO_PERCENT" => RateOfChangeMode::RatioPercent,
            "LOG" => RateOfChangeMode::Log,
            _ => return Err(format!("Unknown rate of change mode {mode}")),
        };
        Ok(RateOfChange::new_with_mode(period, mode))
    } else {
        Ok(RateOfChange::new(period, use_log))
    }
}

fn stochastics(options: &mut Options) -> Result<Stochastics, String> {
    let period_k = options.window("periodK")?;
    let period_d = options.window("periodD")?;
    let d_method = options
        .optional::<String>("dMethod")?
        .map(|method| {
            method
                .parse::<StochasticsDMethod>()
                .map_err(|_| format!("Unknown stochastics dMethod {method}"))
        })
        .transpose()?
        .unwrap_or_default();
    Ok(Stochastics::new_with_params(
        period_k,
        period_d,
        options.optional_window("slowing")?.unwrap_or(1),
        options
            .average("maType")?
            .unwrap_or(MovingAverageType::Simple),
        d_method,
    ))
}
