# Local LLM Issue - SOLVED ✅

## Problem
Provider routing caused structured output failures with local models:
- `LLM_PROVIDER="openai"` → uses TOOLS mode → FAILS
- `LLM_PROVIDER="custom"` → uses JSON mode → WORKS

## Solution
1. Set `LLM_PROVIDER="custom"` in `.env`
2. Patch GenericAPIAdapter to set `litellm.drop_params = True`

## Details
See `LOCAL_LLM_FIX.md` for complete documentation.

## Files Modified
- `.env` - Changed LLM_PROVIDER to "custom"
- `generic_llm_api/adapter.py` - Added drop_params line

## Patch Files
- `patches/generic_llm_adapter_drop_params.patch` - Standard git patch
- `patches/apply_local_llm_fix.sh` - Automated patch script
