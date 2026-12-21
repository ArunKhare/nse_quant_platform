

Script	Apparent Role	Needed for Routine Archival / Owner Runs?
scripts\verify_journal_bronze_parity.py	Verifies journal-vs-Bronze parity (hardcodes data/medallion/bronze/journals)	Not required by the owner, usually only worth running on demand before moving a session out of journals/
scripts\inspect\reconcile_capture_bronze.py	On-demand CLI wrapper around reconcile_capture_session	Optional troubleshooting/reconciliation check; not needed for normal ingestion