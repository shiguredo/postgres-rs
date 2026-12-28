// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! tokio 上で動作する PostgreSQL クライアント。
//!
//! sans I/O なプロトコル実装 (`shiguredo_postgres`) は内部実装であり、
//! 利用者は本クレートだけに依存すればよい。プロトコル実装の公開 API は
//! 以下のモジュールとして再エクスポートされる。
//!
//! - [`constants`] - プロトコル定数 (メッセージ種別・型 OID 等)
//! - [`converters`] - 値の変換 (`Value` 等)
//! - [`datetime`] - `DATE` / `TIME` / `TIMESTAMP` / `TIMESTAMPTZ` / `INTERVAL`
//! - [`error`] - エラー型
//! - [`protocol`] - ワイヤプロトコルのメッセージとレスポンス型
//!
//! TCP/TLS 接続および入出力は本クレートが担当する。
//!
//! 対応 OS は Linux / macOS などの Unix 系 OS である。Windows には対応しない。
//! Unix ドメインソケットを使うため、Windows ではビルドできない。

#[cfg(not(unix))]
compile_error!("shiguredo_tokio_postgres supports Unix-like operating systems only");

pub use shiguredo_postgres::constants;
pub use shiguredo_postgres::converters;
pub use shiguredo_postgres::datetime;
pub use shiguredo_postgres::error;
pub use shiguredo_postgres::protocol;

pub mod batch;
pub mod connection;
pub mod copy_from;
pub mod cursor;
pub mod pool;
pub mod row;
pub mod transaction;
