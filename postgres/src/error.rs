// Copyright 2026, Shiguredo Inc.
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 関連のエラー型。

use crate::protocol::ErrorResponse;
use std::fmt;

/// 結果型のエイリアス。
pub type Result<T> = std::result::Result<T, Error>;

/// サーバーから送られたエラーの詳細情報。
///
/// `code` はサーバーから返された SQLSTATE コードである。
/// `detail` / `hint` / `position` / `constraint` 等は
/// サーバーがエラー応答で送ってきた詳細情報である。
///
/// エラーのサイズを小さく保つため `Box` で包む。
#[derive(Debug, Clone)]
pub struct ServerErrorInfo {
    /// サーバーから返された SQLSTATE コード。
    pub code: String,
    /// サーバーから返されたエラーメッセージ。
    pub message: String,
    /// サーバーから返されたエラーの詳細情報。
    pub detail: Option<String>,
    /// サーバーから返されたエラー解決のヒント。
    pub hint: Option<String>,
    /// サーバーから返されたクエリ内のエラー位置 (1 から始まる文字位置)。
    pub position: Option<String>,
    /// エラーに関連する制約の名前。
    pub constraint: Option<String>,
    /// エラーに関連するスキーマ名。
    pub schema: Option<String>,
    /// エラーに関連するテーブル名。
    pub table: Option<String>,
    /// エラーに関連する列名。
    pub column: Option<String>,
}

impl ServerErrorInfo {
    /// クライアント側エラーのための空の詳細情報を生成する。
    fn client_side(message: String) -> Self {
        Self {
            code: String::new(),
            message,
            detail: None,
            hint: None,
            position: None,
            constraint: None,
            schema: None,
            table: None,
            column: None,
        }
    }
}

/// PostgreSQL 関連の全エラーを表す列挙型。
#[derive(Debug)]
pub enum Error {
    /// どの種別にも当てはまらないサーバーのエラー。
    ///
    /// [`from_error_response`] の表にないクラス (クラス 00、01、02 など) の SQLSTATE を持つ。
    DatabaseError(Box<ServerErrorInfo>),

    /// データの値に関するエラー (クラス 22: データ例外)。
    DataError(Box<ServerErrorInfo>),

    /// 運用上のエラー。
    ///
    /// サーバーの応答ではクラス 08 (接続例外)、26、27、28 (認証の失敗を含む)、34、
    /// 5 で始まるクラス (資源の不足、クエリの取り消し 57014 など)、HV が該当する。
    /// クライアント側では、接続、TLS、タイムアウト、名前解決の失敗に使う。
    OperationalError(Box<ServerErrorInfo>),

    /// 整合性制約の違反 (クラス 23)。
    IntegrityError(Box<ServerErrorInfo>),

    /// トランザクションのロールバックを伴うエラー (クラス 40)。
    ///
    /// 直列化失敗 (40001) やデッドロック (40P01) が含まれる。
    /// トランザクションをやり直せる場合があるため、プログラミングエラーとは区別する。
    TransactionRollbackError(Box<ServerErrorInfo>),

    /// サーバー内部やサーバーとの対話の状態に関するエラー。
    ///
    /// サーバーの応答ではクラス 24、25、2B、2D、2F、38、39、3B、F0、P0、XX が該当する。
    /// クライアント側では、サーバーがプロトコルの手順に反するメッセージを送った場合と、
    /// 実装の前提が崩れた場合 (内部のタスクの異常終了など) に使う。
    InternalError(Box<ServerErrorInfo>),

    /// SQL の誤りによるエラー。
    ///
    /// クラス 20、21、3D、3F、42 (構文エラーやアクセス規則の違反)、44 が該当する。
    ProgrammingError(Box<ServerErrorInfo>),

    /// 対応していない機能の利用 (クラス 0A)。
    ///
    /// クライアント側では、このライブラリが対応しない指定 (複数ホスト、`TLSv1.1` など) に使う。
    NotSupportedError(Box<ServerErrorInfo>),

    /// インターフェイス関連エラー (クライアント側)。
    InterfaceError {
        /// エラーメッセージ。
        message: String,
    },

    /// さらにデータが必要 (Sans I/O 層の状態信号)。
    ///
    /// 受信キューに完全なメッセージが蓄積されるまで呼び出し側が
    /// バイト列を供給してから再度処理を再開する。
    NeedMoreData,

    /// OAuth 認証で新しいトークンが必要 (Sans I/O 層の状態信号)。
    ///
    /// サーバーがトークンを拒否した。呼び出し側は新しいトークンを取得し、
    /// 接続を張り直して認証を再開する。
    NeedOAuthToken,
}

impl Error {
    /// クライアント側のインターフェイスエラーを生成する。
    ///
    /// 引数の不正・プロトコルの誤用等、呼び出し側に原因があるエラーに使う。
    pub fn interface(message: impl Into<String>) -> Self {
        Error::InterfaceError {
            message: message.into(),
        }
    }

    /// クライアント側の内部エラーを生成する。
    ///
    /// サーバー由来の詳細情報は存在しないため、すべて `None` になる。
    pub fn internal(message: impl Into<String>) -> Self {
        Error::InternalError(Box::new(ServerErrorInfo::client_side(message.into())))
    }

    /// クライアント側の運用エラーを生成する。
    ///
    /// 接続が確立できない等、サーバー由来でないエラーに使う。
    pub fn operational(message: impl Into<String>) -> Self {
        Error::OperationalError(Box::new(ServerErrorInfo::client_side(message.into())))
    }

    /// クライアント側の未サポートエラーを生成する。
    pub fn not_supported(message: impl Into<String>) -> Self {
        Error::NotSupportedError(Box::new(ServerErrorInfo::client_side(message.into())))
    }

    /// SQLSTATE コードを取得する。
    ///
    /// クライアント側で発生したエラーの場合は `None` を返す。
    pub fn code(&self) -> Option<&str> {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => {
                Some(info.code.as_str()).filter(|code| !code.is_empty())
            }
            Error::InterfaceError { .. } | Error::NeedMoreData | Error::NeedOAuthToken => None,
        }
    }

    /// エラーメッセージを取得する。
    pub fn message(&self) -> &str {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => &info.message,
            Error::InterfaceError { message } => message,
            Error::NeedMoreData => "Need more data",
            Error::NeedOAuthToken => "Need OAuth token",
        }
    }

    /// サーバーから送られたエラーの詳細情報を取得する。
    pub fn detail(&self) -> Option<&str> {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => info.detail.as_deref(),
            Error::InterfaceError { .. } | Error::NeedMoreData | Error::NeedOAuthToken => None,
        }
    }

    /// サーバーから送られたヒントを取得する。
    pub fn hint(&self) -> Option<&str> {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => info.hint.as_deref(),
            Error::InterfaceError { .. } | Error::NeedMoreData | Error::NeedOAuthToken => None,
        }
    }

    /// エラーが発生したクエリ内の位置 (1 から始まる文字位置) を取得する。
    pub fn position(&self) -> Option<&str> {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => info.position.as_deref(),
            Error::InterfaceError { .. } | Error::NeedMoreData | Error::NeedOAuthToken => None,
        }
    }

    /// 違反した制約名を取得する。
    pub fn constraint(&self) -> Option<&str> {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => info.constraint.as_deref(),
            Error::InterfaceError { .. } | Error::NeedMoreData | Error::NeedOAuthToken => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::DatabaseError(info)
            | Error::DataError(info)
            | Error::OperationalError(info)
            | Error::IntegrityError(info)
            | Error::TransactionRollbackError(info)
            | Error::InternalError(info)
            | Error::ProgrammingError(info)
            | Error::NotSupportedError(info) => {
                if info.code.is_empty() {
                    write!(f, "{}", info.message)
                } else {
                    write!(f, "{}: {}", info.code, info.message)
                }
            }
            Error::InterfaceError { message } => write!(f, "{}", message),
            Error::NeedMoreData => write!(f, "Need more data"),
            Error::NeedOAuthToken => write!(f, "Need OAuth token"),
        }
    }
}

impl std::error::Error for Error {}

/// サーバーからのエラー応答を適切なエラーに変換する。
///
/// SQLSTATE のクラス (先頭 2 文字) でエラー種別を決める。クラスの一覧は PostgreSQL 19 文書の
/// 付録 A PostgreSQL Error Codes による。クラスと種別の対応は下の分岐のとおりで、
/// 全クラスの対応を単体テストで固定している。対応を変えると呼び出し側のエラー処理が
/// 変わるため、変える場合は互換性のない変更として扱う。
/// クエリの取り消し (57014) はクラス 57 の `OperationalError` になる。直列化の失敗と
/// デッドロック (クラス 40) は、やり直せば成功しうるため `TransactionRollbackError` として
/// 区別する。PostgreSQL にクラスが追加された場合は見直す。
pub fn from_error_response(response: &ErrorResponse) -> Error {
    let info = Box::new(ServerErrorInfo {
        code: response.code.clone(),
        message: response.message.clone(),
        detail: response.detail.clone(),
        hint: response.hint.clone(),
        position: response.position.clone(),
        constraint: response.constraint.clone(),
        schema: response.schema.clone(),
        table: response.table.clone(),
        column: response.column.clone(),
    });
    let mut code = info.code.bytes();
    // 1 文字目で分け、同じ 1 文字目に種別の違うクラスがある場合だけ 2 文字目を見る。
    // クラスは 2 文字で決まるため、2 文字に満たないコードはどのクラスにも当たらない。
    match (code.next(), code.next()) {
        (_, None) => Error::DatabaseError(info),
        // クラス 08: 接続例外
        (Some(b'0'), Some(b'8')) => Error::OperationalError(info),
        // クラス 0A: 対応していない機能
        (Some(b'0'), Some(b'A')) => Error::NotSupportedError(info),
        // クラス 20: CASE に該当なし、クラス 21: 行数の違反
        (Some(b'2'), Some(b'0' | b'1')) => Error::ProgrammingError(info),
        // クラス 22: データ例外
        (Some(b'2'), Some(b'2')) => Error::DataError(info),
        // クラス 23: 整合性制約違反
        (Some(b'2'), Some(b'3')) => Error::IntegrityError(info),
        // クラス 24: 不正なカーソル状態、クラス 25: 不正なトランザクション状態
        (Some(b'2'), Some(b'4' | b'5')) => Error::InternalError(info),
        // クラス 26: 不正な SQL 文の名前、クラス 27: トリガーによるデータ変更の違反、
        // クラス 28: 不正な認可の指定 (パスワード認証の失敗を含む)
        (Some(b'2'), Some(b'6' | b'7' | b'8')) => Error::OperationalError(info),
        // クラス 2B: 依存する権限記述子が残っている、クラス 2D: 不正なトランザクションの終了、
        // クラス 2F: SQL ルーチンの例外
        (Some(b'2'), Some(b'B' | b'D' | b'F')) => Error::InternalError(info),
        // クラス 34: 不正なカーソル名
        (Some(b'3'), Some(b'4')) => Error::OperationalError(info),
        // クラス 38: 外部ルーチンの例外、クラス 39: 外部ルーチンの呼び出し例外、
        // クラス 3B: セーブポイントの例外
        (Some(b'3'), Some(b'8' | b'9' | b'B')) => Error::InternalError(info),
        // クラス 3D: 不正なカタログ名、クラス 3F: 不正なスキーマ名
        (Some(b'3'), Some(b'D' | b'F')) => Error::ProgrammingError(info),
        // クラス 40: トランザクションのロールバック (直列化の失敗やデッドロック)
        (Some(b'4'), Some(b'0')) => Error::TransactionRollbackError(info),
        // クラス 42: 構文エラーまたはアクセス規則の違反、クラス 44: WITH CHECK OPTION の違反
        (Some(b'4'), Some(b'2' | b'4')) => Error::ProgrammingError(info),
        // クラス 53: 資源の不足、クラス 54: プログラムの制限の超過、
        // クラス 55: 前提を満たさないオブジェクト、クラス 57: 運用者の介入、
        // クラス 58: システムエラー
        (Some(b'5'), _) => Error::OperationalError(info),
        // クラス F0: 設定ファイルのエラー
        (Some(b'F'), _) => Error::InternalError(info),
        // クラス HV: 外部データラッパーのエラー
        (Some(b'H'), _) => Error::OperationalError(info),
        // クラス P0: PL/pgSQL のエラー
        (Some(b'P'), _) => Error::InternalError(info),
        // クラス XX: 内部エラー
        (Some(b'X'), _) => Error::InternalError(info),
        _ => Error::DatabaseError(info),
    }
}

/// 資格情報を送った後に届いたエラー応答をエラーに変換する。
///
/// サーバーや中継が受け取った資格情報を本文に含めても、呼び出し側のエラーやログへ
/// 流れないよう、本文と詳細は捨てて定型文に置き換える。
/// SQLSTATE は PostgreSQL の形式 (数字と英大文字の 5 文字) のときだけ残し、
/// 種別は [`from_error_response`] と同じ規則で決める。形式に合わない場合は
/// SQLSTATE のない `OperationalError` を返す。
pub(crate) fn from_error_response_after_credentials(code: &str) -> Error {
    const MESSAGE: &str = "Server rejected startup after credentials were sent";
    // PostgreSQL 19 の src/pl/plpgsql/src/pl_gram.y が RAISE の SQLSTATE に課すのと同じ形式で、
    // 付録 A のエラーコードはすべてこの形式に収まる。形式が将来変わった場合はここを見直す。
    // それ以外の文字列を SQLSTATE として残すと、任意の文字列を呼び出し側へ運べてしまう。
    let is_sqlstate = code.len() == 5
        && code
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte.is_ascii_uppercase());
    if !is_sqlstate {
        return Error::operational(MESSAGE);
    }
    from_error_response(&ErrorResponse {
        code: code.to_string(),
        message: MESSAGE.to_string(),
        ..ErrorResponse::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SQLSTATE コードを持つサーバーエラー応答を組み立てる。
    fn response(code: &str, message: &str) -> ErrorResponse {
        ErrorResponse {
            code: code.to_string(),
            message: message.to_string(),
            ..ErrorResponse::default()
        }
    }

    #[test]
    fn test_client_side_error_has_no_sqlstate_and_no_leading_colon() {
        // クライアント側のエラーは SQLSTATE を持たない。
        let error = Error::operational("connection failed");
        assert_eq!(error.code(), None);
        assert_eq!(error.to_string(), "connection failed");

        let error = Error::internal("protocol error");
        assert_eq!(error.code(), None);
        assert_eq!(error.to_string(), "protocol error");
    }

    /// サーバーのエラー応答から作ったエラーが SQLSTATE を保持し、
    /// 文字列表現が「SQLSTATE: メッセージ」になることを確認する。
    #[test]
    fn test_server_error_keeps_sqlstate() {
        let error = from_error_response(&response("57014", "canceling statement"));
        assert_eq!(error.code(), Some("57014"));
        assert_eq!(error.to_string(), "57014: canceling statement");
    }

    /// エラー種別を、比較できる名前に変える。
    fn kind(error: &Error) -> &'static str {
        match error {
            Error::DatabaseError(_) => "Database",
            Error::DataError(_) => "Data",
            Error::OperationalError(_) => "Operational",
            Error::IntegrityError(_) => "Integrity",
            Error::TransactionRollbackError(_) => "TransactionRollback",
            Error::InternalError(_) => "Internal",
            Error::ProgrammingError(_) => "Programming",
            Error::NotSupportedError(_) => "NotSupported",
            Error::InterfaceError { .. } => "Interface",
            Error::NeedMoreData => "NeedMoreData",
            Error::NeedOAuthToken => "NeedOAuthToken",
        }
    }

    /// PostgreSQL 19 が定義するすべてのクラスについて、決めた種別になることを検証する。
    #[test]
    fn test_sqlstate_classes_map_to_error_kinds() {
        // 左は src/backend/utils/errcodes.txt にあるクラスの代表的なコード、
        // 右は from_error_response が返す種別。
        let expected = [
            // 成功、警告、データなし、未完了の文はエラーとして届かないが、届いた場合は既定の種別。
            ("00000", "Database"),
            ("01000", "Database"),
            ("02000", "Database"),
            ("03000", "Database"),
            ("08006", "Operational"),
            ("09000", "Database"),
            ("0A000", "NotSupported"),
            ("0B000", "Database"),
            ("0F000", "Database"),
            ("0L000", "Database"),
            ("0P000", "Database"),
            ("0Z000", "Database"),
            ("10608", "Database"),
            ("20000", "Programming"),
            ("21000", "Programming"),
            ("22012", "Data"),
            ("23505", "Integrity"),
            ("24000", "Internal"),
            // 失敗したトランザクションの中で文を実行した場合。
            ("25P02", "Internal"),
            ("26000", "Operational"),
            ("27000", "Operational"),
            // パスワード認証の失敗。
            ("28P01", "Operational"),
            ("2BP01", "Internal"),
            ("2D000", "Internal"),
            ("2F000", "Internal"),
            ("34000", "Operational"),
            ("38000", "Internal"),
            ("39000", "Internal"),
            ("3B001", "Internal"),
            ("3D000", "Programming"),
            ("3F000", "Programming"),
            ("40001", "TransactionRollback"),
            ("40P01", "TransactionRollback"),
            ("42601", "Programming"),
            ("44000", "Programming"),
            ("53300", "Operational"),
            ("54000", "Operational"),
            ("55P03", "Operational"),
            // 文のキャンセル。
            ("57014", "Operational"),
            ("58030", "Operational"),
            ("F0000", "Internal"),
            ("HV000", "Operational"),
            // PL/pgSQL の RAISE EXCEPTION。
            ("P0001", "Internal"),
            ("XX000", "Internal"),
            // PostgreSQL が定義しないクラスと、クラスを決められない 2 文字未満のコード。
            ("ZZ000", "Database"),
            ("", "Database"),
            ("4", "Database"),
            ("5", "Database"),
            ("F", "Database"),
            ("H", "Database"),
            ("P", "Database"),
            ("X", "Database"),
        ];
        for (code, expected_kind) in expected {
            let error = from_error_response(&response(code, "message"));
            assert_eq!(
                kind(&error),
                expected_kind,
                "SQLSTATE {code:?} の種別が違います"
            );
            // 種別によらず、SQLSTATE はそのまま保持する。空のコードは持たないものとして扱う。
            assert_eq!(error.code(), Some(code).filter(|code| !code.is_empty()));
        }
    }

    /// SQLSTATE のクラス 40 (40001 と 40P01) を `TransactionRollbackError` に分類し、
    /// クラス 42 を `ProgrammingError`、クラス 23 を `IntegrityError` のまま分類することを確認する。
    #[test]
    fn test_transaction_rollback_classes() {
        // クラス 40 は再試行対象のトランザクションロールバックとして分類する。
        let serialization = from_error_response(&response("40001", "could not serialize access"));
        assert!(matches!(serialization, Error::TransactionRollbackError(_)));
        let deadlock = from_error_response(&response("40P01", "deadlock detected"));
        assert!(matches!(deadlock, Error::TransactionRollbackError(_)));
        // クラス 42 はプログラミングエラーのまま。
        let syntax = from_error_response(&response("42601", "syntax error"));
        assert!(matches!(syntax, Error::ProgrammingError(_)));
        // クラス 23 は整合性エラーのまま。
        let unique = from_error_response(&response("23505", "duplicate key"));
        assert!(matches!(unique, Error::IntegrityError(_)));
    }
}
