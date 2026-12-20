//! Encode planning for the processing plane (spec: "Processing plane").
//!
//! - [`ladder`]: the default H.264 ladder and output-size rules (rungs never exceed
//!   the source).
//! - [`plan`]: frame-exact chunk plans: 2 s closed GOPs, 4 s segments, 60 s chunks,
//!   and warm-up frames that are encoded then dropped.
//! - [`probe`]: ffprobe the source and decide whether it can be processed.
//! - [`ffmpeg`]: the ffmpeg/x264 command for one chunk: one decode, every rung,
//!   keyframes forced onto the absolute GOP grid so all rungs align for ABR.
//! - [`encoders`]: which encoders this ffmpeg has (SVT-AV1 or libaom for AV1).
//! - [`asr`]: speech-to-text captions through an external command (Whisper).

pub mod asr;
pub mod encoders;
pub mod ffmpeg;
pub mod job;
pub mod ladder;
pub mod plan;
pub mod probe;
pub mod run;
