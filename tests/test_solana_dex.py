import base64
import hashlib

import pytest

from quant_research.solana_dex import (
    PUMPSWAP_FEE_CONFIG,
    RAYDIUM_CPMM_PROGRAM_ID,
    SPL_TOKEN_PROGRAM_ID,
    PumpSwapDiscovery,
    SolanaAccount,
    SolanaRpcClient,
    _base58_decode,
    _base58_encode,
    find_program_address,
    parse_pumpswap_fee_config,
    parse_token_2022_transfer_fee_config,
    token_2022_mint_extensions_supported,
    token_account_amount,
)


def test_pda_derivation_returns_a_valid_solana_address() -> None:
    address = find_program_address([b"pool", b"state"], RAYDIUM_CPMM_PROGRAM_ID)

    assert len(_base58_decode(address)) == 32


def test_spl_token_amount_is_read_from_account_data() -> None:
    payload = bytearray(165)
    payload[64:72] = (123_456).to_bytes(8, "little")
    account = SolanaAccount("vault", SPL_TOKEN_PROGRAM_ID, bytes(payload), 1)

    assert token_account_amount(account) == 123_456


def test_token_2022_transfer_fee_extension_decodes_both_epoch_schedules() -> None:
    data = bytearray(83 + 4 + 108)
    data[82] = 1  # Mint account type
    data[83:85] = (1).to_bytes(2, "little")
    data[85:87] = (108).to_bytes(2, "little")
    extension = 87
    data[extension + 72 : extension + 80] = (3).to_bytes(8, "little")
    data[extension + 80 : extension + 88] = (9).to_bytes(8, "little")
    data[extension + 88 : extension + 90] = (100).to_bytes(2, "little")
    data[extension + 90 : extension + 98] = (8).to_bytes(8, "little")
    data[extension + 98 : extension + 106] = (4).to_bytes(8, "little")
    data[extension + 106 : extension + 108] = (250).to_bytes(2, "little")

    config, parsed = parse_token_2022_transfer_fee_config(bytes(data))

    assert parsed is True
    assert config is not None
    assert config.older.epoch == 3
    assert config.older.maximum_fee == 9
    assert config.older.basis_points == 100
    assert config.newer.epoch == 8
    assert config.newer.maximum_fee == 4
    assert config.newer.basis_points == 250


def test_malformed_token_2022_extensions_remain_unknown() -> None:
    data = bytes(83)

    config, parsed = parse_token_2022_transfer_fee_config(data)

    assert config is None
    assert parsed is False


@pytest.mark.parametrize("extension_type", [18, 19])
def test_metadata_only_token_2022_extensions_are_supported(extension_type: int) -> None:
    data = bytearray(166 + 4 + 4)
    data[165] = 1
    data[166:168] = extension_type.to_bytes(2, "little")
    data[168:170] = (4).to_bytes(2, "little")
    assert token_2022_mint_extensions_supported(bytes(data))


@pytest.mark.parametrize("extension_type", [1, 4, 12, 0xFFFF])
def test_economic_or_unknown_token_2022_extensions_are_rejected(extension_type: int) -> None:
    data = bytearray(170)
    data[165] = 1
    data[166:168] = extension_type.to_bytes(2, "little")
    data[168:170] = (0).to_bytes(2, "little")
    assert not token_2022_mint_extensions_supported(bytes(data))


def test_rpc_client_decodes_multiple_accounts(monkeypatch) -> None:
    payload = bytearray(165)
    payload[64:72] = (42).to_bytes(8, "little")
    encoded = base64.b64encode(payload).decode()
    client = SolanaRpcClient("https://example.invalid")
    monkeypatch.setattr(
        client,
        "call",
        lambda method, params: {
            "context": {"slot": 77},
            "value": [
                {
                    "owner": SPL_TOKEN_PROGRAM_ID,
                    "lamports": 1,
                    "data": [encoded, "base64"],
                }
            ],
        },
    )

    result = client.get_multiple_accounts(["vault"])

    assert result.slot == 77
    assert token_account_amount(result.accounts[0]) == 42


def test_pumpswap_pool_decoder_reads_vaults_and_mints() -> None:
    data = bytearray(211)
    data[:8] = hashlib.sha256(b"account:Pool").digest()[:8]
    base_mint = bytes(range(1, 33))
    quote_mint = bytes(range(33, 65))
    base_vault = bytes(range(65, 97))
    quote_vault = bytes(range(97, 129))
    data[43:75] = base_mint
    data[75:107] = quote_mint
    data[139:171] = base_vault
    data[171:203] = quote_vault

    info = PumpSwapDiscovery._decode_pool(
        SolanaAccount("pool", "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA", bytes(data), 1)
    )

    assert info is not None
    assert info.base_mint == _base58_encode(base_mint)
    assert info.quote_mint == _base58_encode(quote_mint)
    assert info.base_vault == _base58_encode(base_vault)
    assert info.quote_vault == _base58_encode(quote_vault)


def test_pumpswap_fee_config_selects_flat_and_market_cap_tier_fees() -> None:
    data = bytearray(41 + 24 + 4 + 2 * 40 + 4 + 40)
    data[:8] = hashlib.sha256(b"account:FeeConfig").digest()[:8]
    data[41:65] = b"".join(value.to_bytes(8, "little") for value in (20, 5, 0))
    data[65:69] = (2).to_bytes(4, "little")
    cursor = 69
    for threshold, rates in (
        (0, (100, 20, 5)),
        (50_000_000, (50, 5, 0)),
    ):
        data[cursor : cursor + 16] = threshold.to_bytes(16, "little")
        data[cursor + 16 : cursor + 40] = b"".join(value.to_bytes(8, "little") for value in rates)
        cursor += 40
    data[cursor : cursor + 4] = (1).to_bytes(4, "little")
    cursor += 4
    data[cursor : cursor + 16] = (0).to_bytes(16, "little")
    data[cursor + 16 : cursor + 40] = b"".join(value.to_bytes(8, "little") for value in (80, 10, 5))

    config = parse_pumpswap_fee_config(bytes(data))

    assert config.flat_fees == (20, 5, 0)
    assert config.fees_for_pool(canonical=False, market_cap=None, quote_mint="other-mint") == (
        20,
        5,
        0,
    )
    assert config.fees_for_pool(
        canonical=True,
        market_cap=60_000_000,
        quote_mint="So11111111111111111111111111111111111111112",
    ) == (50, 5, 0)
    assert config.fees_for_pool(
        canonical=True,
        market_cap=1,
        quote_mint="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    ) == (80, 10, 5)


def test_pumpswap_fee_config_requires_fee_program_owner() -> None:
    class FakeRpc:
        def get_multiple_accounts(self, addresses):
            assert addresses == (PUMPSWAP_FEE_CONFIG,)
            return type(
                "Result",
                (),
                {"accounts": (SolanaAccount(PUMPSWAP_FEE_CONFIG, "wrong-owner", b"", 0),)},
            )()

    with pytest.raises(Exception, match="unexpected owner"):
        PumpSwapDiscovery(FakeRpc()).fee_config()
