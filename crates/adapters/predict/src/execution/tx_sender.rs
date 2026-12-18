//! Predict EOA 直发交易面（position ops 发送层——Manage positions 合同：
//! 无 relayer，钱包直发 + 自付 BNB gas）。
//!
//! 职责：calldata（position_ops 编码产物）→ EIP-155 签名交易 →
//! `eth_sendRawTransaction` → tx hash。nonce/gas 由 RPC
//! （`eth_getTransactionCount`/`eth_estimateGas`）逐次取——不缓存
//! （低频操作，正确性优先）。
//!
//! prepare/submit/reconcile 分离归 octopus 门户（position_operations
//! 表）；本层只是**发送原语**：同 description 多次调用发多笔交易——
//! 幂等控制不在本层。

use alloy::signers::local::PrivateKeySigner;
use alloy_primitives::{Address, B256, U256, hex};
use nautilus_network::http::{HttpClient, HttpClientError, HttpRedirectPolicy, Method};

/// 直发交易签名器 + RPC 提交器。
pub struct EoaTxSender {
    signer: PrivateKeySigner,
    client: HttpClient,
    rpc_url: String,
    chain_id: u64,
}

/// 一笔已签名的待发交易（raw bytes）。
pub struct SignedTx {
    pub raw: Vec<u8>,
    pub tx_hash: B256,
}

#[derive(Clone, Debug)]
struct EthTxEnvelope {
    nonce: U256,
    gas_price: U256,
    gas_limit: U256,
    to: Address,
    value: U256,
    data: Vec<u8>,
    chain_id: u64,
}

impl EoaTxSender {
    /// # Errors
    /// 私钥非法 / HTTP client 构造失败。
    pub fn new(
        key_hex: &str,
        rpc_url: &str,
        chain_id: u64,
        timeout_secs: u64,
        proxy_url: Option<String>,
    ) -> Result<Self, String> {
        let signer = <PrivateKeySigner as std::str::FromStr>::from_str(key_hex)
            .map_err(|e| format!("invalid wallet key: {e}"))?;
        Ok(Self {
            signer,
            client: HttpClient::builder()
                .redirect_policy(HttpRedirectPolicy::Reject)
                .redact_url(true)
                .timeout_secs(timeout_secs)
                .maybe_proxy_url(proxy_url)
                .build()
                .map_err(|e| format!("rpc client: {e}"))?,
            rpc_url: rpc_url.trim_end_matches('/').to_owned(),
            chain_id,
        })
    }

    #[must_use]
    pub fn address(&self) -> Address {
        self.signer.address()
    }

    async fn rpc(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let body = serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": method, "params": params
        });
        let response = self
            .client
            .request(
                Method::POST,
                self.rpc_url.clone(),
                None,
                None,
                Some(serde_json::to_vec(&body).map_err(|e| e.to_string())?),
                None,
                None,
            )
            .await
            .map_err(|e: HttpClientError| e.to_string())?;
        if !response.status.is_success() {
            return Err(format!("RPC {method}: HTTP {}", response.status.as_u16()));
        }
        let value: serde_json::Value =
            serde_json::from_slice(&response.body).map_err(|e| e.to_string())?;
        if let Some(error) = value.get("error") {
            let code = error["code"]
                .as_i64()
                .map_or_else(|| "unknown".to_owned(), |code| code.to_string());
            return Err(format!("RPC {method} failed (code {code})"));
        }
        if value["jsonrpc"] != "2.0" || value["id"] != 1 || value.get("result").is_none() {
            return Err(format!("RPC {method} returned an invalid response"));
        }
        Ok(value)
    }

    async fn next_nonce(&self) -> Result<U256, String> {
        let v = self
            .rpc(
                "eth_getTransactionCount",
                serde_json::json!([format!("{:#x}", self.signer.address()), "pending"]),
            )
            .await?;
        v.get("result")
            .and_then(|r| r.as_str())
            .and_then(|s| U256::from_str_radix(s.trim_start_matches("0x"), 16).ok())
            .ok_or_else(|| format!("eth_getTransactionCount malformed: {v}"))
    }

    async fn estimate_gas(&self, to: Address, data: &[u8]) -> Result<U256, String> {
        let v = self
            .rpc(
                "eth_estimateGas",
                serde_json::json!([{
                    "from": format!("{:#x}", self.signer.address()),
                    "to": format!("{to:#x}"),
                    "data": format!("0x{}", hex::encode(data)),
                }]),
            )
            .await?;
        v.get("result")
            .and_then(|r| r.as_str())
            .and_then(|s| U256::from_str_radix(s.trim_start_matches("0x"), 16).ok())
            .ok_or_else(|| format!("eth_estimateGas malformed: {v}"))
    }

    async fn gas_price(&self) -> Result<U256, String> {
        let v = self.rpc("eth_gasPrice", serde_json::json!([])).await?;
        v.get("result")
            .and_then(|r| r.as_str())
            .and_then(|s| U256::from_str_radix(s.trim_start_matches("0x"), 16).ok())
            .ok_or_else(|| format!("eth_gasPrice malformed: {v}"))
    }

    /// Calls a contract at the block of a confirmed operation for balance projection.
    pub async fn read_at(
        &self,
        token: Address,
        data: Vec<u8>,
        block: &str,
    ) -> Result<Vec<u8>, String> {
        let result = self
            .rpc(
                "eth_call",
                serde_json::json!([
                    { "to": format!("{token:#x}"), "data": format!("0x{}", hex::encode(data)) },
                    block,
                ]),
            )
            .await?;
        result["result"]
            .as_str()
            .and_then(|value| hex::decode(value.trim_start_matches("0x")).ok())
            .ok_or_else(|| "invalid eth_call result for position operation balance".to_owned())
    }

    /// 构造 + 签名一笔 legacy EIP-155 交易（calldata 直发——position
    /// ops 的 ERC-1155 调用不预付 value）。
    ///
    /// # Errors
    /// RPC 读失败（nonce/gas）或签名失败。
    pub async fn sign(&self, to: Address, data: Vec<u8>) -> Result<SignedTx, String> {
        let nonce = self.next_nonce().await?;
        let gas_price = self.gas_price().await?;
        let estimated = self.estimate_gas(to, &data).await?;
        // 估计值 + 30% 余量（1155 合约的 partition 数组路径有分支开销）。
        let gas_limit = estimated.saturating_mul(U256::from(13)) / U256::from(10);
        let tx = EthTxEnvelope {
            nonce,
            gas_price,
            gas_limit,
            to,
            value: U256::ZERO,
            data,
            chain_id: self.chain_id,
        };
        let (raw, tx_hash) = sign_legacy(&self.signer, &tx)?;
        Ok(SignedTx { raw, tx_hash })
    }

    /// 提交已签交易（`eth_sendRawTransaction`）——返回 tx hash（与
    /// SignedTx.tx_hash 一致；提交失败时交易**可能已在网络中**——
    /// 调用方按 hash 对账，不得盲重发）。
    ///
    /// # Errors
    /// RPC 提交失败（mempool 拒绝等——结局未知归对账域）。
    pub async fn send_raw(&self, raw: &[u8]) -> Result<B256, String> {
        let v = self
            .rpc(
                "eth_sendRawTransaction",
                serde_json::json!([format!("0x{}", hex::encode(raw))]),
            )
            .await?;
        v.get("result")
            .and_then(|r| r.as_str())
            .and_then(|s| alloy_primitives::hex::decode(s.trim_start_matches("0x")).ok())
            .and_then(|bytes| B256::try_from(bytes.as_slice()).ok())
            .ok_or_else(|| "eth_sendRawTransaction returned an invalid hash".to_owned())
    }

    /// 回执查询（reconcile 面：None = 未上链/未确认）。
    ///
    /// # Errors
    /// RPC 失败。
    pub async fn receipt(&self, tx_hash: B256) -> Result<Option<serde_json::Value>, String> {
        let v = self
            .rpc(
                "eth_getTransactionReceipt",
                serde_json::json!([format!("{tx_hash:#x}")]),
            )
            .await?;
        Ok(v.get("result").cloned().filter(|r| !r.is_null()))
    }
}

/// legacy (type-0) EIP-155 签名，编码用 alloy 的标准 TxLegacy（任意长度
/// calldata；持仓操作的数据至少 68 字节）。
fn sign_legacy(signer: &PrivateKeySigner, tx: &EthTxEnvelope) -> Result<(Vec<u8>, B256), String> {
    use alloy::consensus::SignableTransaction as _;
    use alloy::signers::SignerSync;

    let narrow = |name: &str, value: U256| {
        u64::try_from(value).map_err(|_| format!("tx {name} exceeds u64"))
    };
    let legacy = alloy::consensus::TxLegacy {
        chain_id: Some(tx.chain_id),
        nonce: narrow("nonce", tx.nonce)?,
        gas_price: u128::try_from(tx.gas_price).map_err(|_| "tx gas price exceeds u128")?,
        gas_limit: narrow("gas limit", tx.gas_limit)?,
        to: if tx.to == Address::ZERO {
            alloy_primitives::TxKind::Create
        } else {
            alloy_primitives::TxKind::Call(tx.to)
        },
        value: tx.value,
        input: tx.data.clone().into(),
    };
    let signature = signer
        .sign_hash_sync(&legacy.signature_hash())
        .map_err(|e| format!("tx signing: {e}"))?;
    let envelope = alloy::consensus::TxEnvelope::Legacy(legacy.into_signed(signature));
    let mut raw = Vec::new();
    alloy::rlp::Encodable::encode(&envelope, &mut raw);
    let tx_hash = alloy_primitives::keccak256(&raw);
    Ok((raw, tx_hash))
}
