# Feature 001: Amplitude Raw ETL - Documentation Index

## Quick Navigation

| Document | Purpose | Key Sections |
|----------|---------|--------------|
| [README.md](README.md) | Quick reference guide | Quick start, feature overview |
| [RESEARCH.md](RESEARCH.md) | Codebase analysis and research findings | ETL architecture, API integration, database schema |
| [PLANNING.md](PLANNING.md) | Implementation plan and design decisions | Architecture, design patterns, batch processing |
| [IMPLEMENTATION_TESTS.md](IMPLEMENTATION_TESTS.md) | **Post-implementation changes**, test scenarios | **Generated column fix**, test results |
| [FINAL_TEST_REPORT.md](FINAL_TEST_REPORT.md) | Detailed test results with metrics | Performance analysis, data quality |
| [SUMMARY.md](SUMMARY.md) | Complete feature summary | Technical highlights, deployment guide |

---

## Where to Find Specific Information

### Post-Implementation Changes & Fixes
📍 **[IMPLEMENTATION_TESTS.md](IMPLEMENTATION_TESTS.md)** - "Post-Implementation Changes" section (lines 7-58)

**Key Changes Documented**:
1. **Generated Column Handling** (insert_id exclusion)
   - Problem description
   - Error details
   - Root cause analysis
   - Solution with code examples
   - Files modified

### Design Decisions
📍 **[PLANNING.md](PLANNING.md)**

**Key Decisions**:
- Strategy Pattern for RawETL (lines 42-68)
- JSONB handling with psycopg2.extras.Json (lines 225-272)
- Batch processing strategy (lines 225-272)
- Configuration structure (lines 274-306)

### Architecture & Patterns
📍 **[RESEARCH.md](RESEARCH.md)** and **[PLANNING.md](PLANNING.md)**

**Architecture Hierarchy**:
- BaseETL → RawETL → AmplitudeETL (Research.md, lines 10-29)
- Class structure and relationships (Planning.md, lines 27-41)

### Test Results & Validation
📍 **[FINAL_TEST_REPORT.md](FINAL_TEST_REPORT.md)**

**Comprehensive Test Results**:
- Test execution results (lines 20-60)
- Performance metrics (lines 62-110)
- Data quality analysis (lines 112-145)
- Issues encountered and resolved (lines 176-195)

### Implementation Code
📍 **Source Code**

**Core Files**:
- `src/etl/base/raw_etl.py` - Base class (240 lines)
- `src/etl/raw/amplitude_etl.py` - Amplitude implementation (220 lines)
- `src/etl/raw/__init__.py` - Package exports

**Modified Files**:
- `config/etl_config.yaml` - Added Amplitude config (lines 8-14, 197-204)
- `src/etl/__init__.py` - Added imports (lines 2, 7-9, 45, 50)
- `src/main/run_etl.py` - Added orchestration (lines 4, 138-141, 177-192)

---

## Critical Implementation Details

### 1. Generated Column Handling (POST-IMPLEMENTATION FIX)
📍 **Location**: IMPLEMENTATION_TESTS.md, lines 7-58

**Why This Matters**: PostgreSQL generated columns cannot accept INSERT values. Our solution explicitly excludes `insert_id` from INSERT statements by overriding the `load()` method.

**Code Location**: `src/etl/raw/amplitude_etl.py`, lines 201-251

### 2. JSONB Type Casting
📍 **Location**: PLANNING.md, lines 225-272

**Why This Matters**: Proper JSONB handling requires using `psycopg2.extras.Json` adapter to ensure PostgreSQL receives correctly typed JSONB data.

**Code Location**: `src/etl/raw/amplitude_etl.py`, line 195

### 3. Batch Processing
📍 **Location**: PLANNING.md, lines 225-272; FINAL_TEST_REPORT.md, lines 62-80

**Why This Matters**: Efficient batch processing (1,000 rows/batch) enables handling large data volumes without memory issues.

**Code Location**: `src/etl/raw/amplitude_etl.py`, line 230

---

## Common Questions & Answers

### Q: Where is the fix for the insert_id column issue documented?
**A**: [IMPLEMENTATION_TESTS.md](IMPLEMENTATION_TESTS.md), "Post-Implementation Changes" section (lines 7-58)

### Q: Why did we override the load() method?
**A**: To exclude PostgreSQL generated columns (insert_id) from INSERT statements. Details in IMPLEMENTATION_TESTS.md.

### Q: How does JSONB insertion work?
**A**: Using `psycopg2.extras.Json` adapter. See PLANNING.md, lines 225-272.

### Q: What's the expected daily volume?
**A**: ~2,500-10,000 events/day. See FINAL_TEST_REPORT.md for performance metrics.

### Q: How do I run the ETL?
**A**: `python -m src.main.run_etl` - See README.md for quick start.

### Q: What test results validate the feature?
**A**: FINAL_TEST_REPORT.md shows 2,535 events loaded successfully with 100% success rate.

---

## Documentation Workflow

### Phase 1: Research
- ✅ Created RESEARCH.md
- Analyzed codebase structure
- Researched Amplitude Export API
- Documented database schema requirements

### Phase 2: Planning
- ✅ Created PLANNING.md
- Designed RawETL base class with Strategy Pattern
- Planned JSONB handling approach
- Outlined batch processing strategy
- Added post-implementation note (after testing)

### Phase 3: Implementation & Testing
- ✅ Created IMPLEMENTATION_TESTS.md
- **Added "Post-Implementation Changes" section**
- Documented test scenarios and results
- Created FINAL_TEST_REPORT.md with detailed metrics
- Created SUMMARY.md for feature overview
- Created README.md for quick reference

---

## Maintenance Guide

### Where to Update When...

**Adding new data source (S3ETL, FileETL)**:
1. Inherit from RawETL base class
2. Document in RESEARCH.md (new section)
3. Update PLANNING.md with new implementation plan
4. Follow same testing workflow

**Troubleshooting production issues**:
1. Check FINAL_TEST_REPORT.md for similar issues
2. Review IMPLEMENTATION_TESTS.md "Known Issues" section
3. Check source code comments in amplitude_etl.py

**Optimizing performance**:
1. Review FINAL_TEST_REPORT.md performance breakdown
2. Adjust batch_size in config/etl_config.yaml
3. Document changes in IMPLEMENTATION_TESTS.md

---

**Last Updated**: October 7, 2025  
**Status**: ✅ Production Ready  
**Total Documentation**: 6 files, ~2,000 lines

