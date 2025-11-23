# Feature 001: Amplitude Raw ETL

## Quick Reference

**Status**: ✅ **PRODUCTION READY**  
**Implementation Date**: October 7, 2025  
**Test Status**: All tests passed (2,535 events loaded successfully)

## What This Feature Does

Extracts raw event data from Amplitude Export API and loads it into PostgreSQL for downstream processing.

```
Amplitude API → AmplitudeETL → raw.amplitude_raw_events (JSONB)
```

## Quick Start

### 1. Set Environment Variables
```bash
export AMPLITUDE_API_KEY="your_api_key"
export AMPLITUDE_SECRET_KEY="your_secret_key"
```

### 2. Run ETL
```bash
python -m src.main.run_etl
```

### 3. Verify Data
```sql
SELECT COUNT(*) FROM raw.amplitude_raw_events;
```

## Documentation

| Document | Purpose |
|----------|---------|
| [RESEARCH.md](RESEARCH.md) | Codebase analysis and API research |
| [PLANNING.md](PLANNING.md) | Implementation plan and design decisions |
| [IMPLEMENTATION_TESTS.md](IMPLEMENTATION_TESTS.md) | Test scenarios and validation |
| [FINAL_TEST_REPORT.md](FINAL_TEST_REPORT.md) | Detailed test results and metrics |
| [SUMMARY.md](SUMMARY.md) | Complete feature summary |

## Key Features

- ✅ **Automated extraction** of yesterday's events
- ✅ **JSONB storage** for flexible querying
- ✅ **Batch processing** (1,000 rows/batch)
- ✅ **Error handling** with retry logic
- ✅ **Full integration** with ETL orchestration

## Files Created

### Core Implementation
- `src/etl/base/raw_etl.py` - Abstract base class
- `src/etl/raw/amplitude_etl.py` - Amplitude implementation
- `src/etl/raw/__init__.py` - Package initialization

### Configuration & Integration
- Modified `config/etl_config.yaml` - Added Amplitude config
- Modified `src/etl/__init__.py` - Added exports
- Modified `src/main/run_etl.py` - Integrated into orchestration

## Test Results Summary

**Total Events Processed**: 2,535  
**Success Rate**: 100%  
**Processing Time**: ~10 seconds  
**Unique Users**: 428  
**Event Types**: 28  

## Next Steps

1. ✅ **Production Ready**: Feature is ready for daily use
2. Schedule daily runs (recommended: 2 AM)
3. Monitor performance and data quality
4. Downstream processing: Use SQL functions for staging/dimension tables

## Support

For issues or questions, refer to:
- [IMPLEMENTATION_TESTS.md](IMPLEMENTATION_TESTS.md) for troubleshooting
- [FINAL_TEST_REPORT.md](FINAL_TEST_REPORT.md) for detailed metrics
- Source code docstrings for implementation details

