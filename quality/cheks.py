"""
Data Quality Checks for Silver Layer
Validates article data for:
- titre: not empty
- date: not missing
- contenu: minimum length (100 chars)
- url: starts with http
"""

import pandas as pd
import os
import logging

logger = logging.getLogger(__name__)

def check_titre_not_empty(df):
    """Check that titre is not empty"""
    return df['titre'].notnull() & (df['titre'].str.strip() != '')

def check_date_not_missing(df):
    """Check that date is present and not empty"""
    return df['date'].notnull() & (df['date'].astype(str).str.strip() != '')

def check_contenu_length(df, min_length=100):
    """Check that contenu is longer than minimum length"""
    return df['contenu'].notnull() & (df['contenu'].str.len() > min_length)

def check_url_starts_with_http(df):
    """Check that URL starts with http/https"""
    return df['url'].notnull() & df['url'].str.startswith('http')

def run_quality_checks(df, source=None, date=None, min_content_length=100):
    """
    Run all quality checks on dataframe
    Returns (pass_count, fail_count, failed_rows_df)
    """
    if df.empty:
        logger.warning(f"Empty dataframe for {source}/{date}")
        return 0, 0, pd.DataFrame()
    
    checks = {
        'titre_not_empty': check_titre_not_empty(df),
        'date_not_missing': check_date_not_missing(df),
        'contenu_length': check_contenu_length(df, min_length=min_content_length),
        'url_valid': check_url_starts_with_http(df)
    }
    
    # Combine all checks - row passes if all checks pass
    all_pass = pd.DataFrame(checks).all(axis=1)
    
    pass_count = all_pass.sum()
    fail_count = (~all_pass).sum()
    failed_rows = df[~all_pass]
    
    # Log results
    quality_pct = (pass_count / len(df)) * 100 if len(df) > 0 else 0
    logger.info(f"Quality check for {source}/{date}: {pass_count}/{len(df)} passed ({quality_pct:.1f}%)")
    
    if fail_count > 0:
        logger.warning(f"  {fail_count} rows failed quality checks")
        # Log details of failures
        for idx, row in failed_rows.iterrows():
            failures = []
            if not checks['titre_not_empty'].iloc[idx]:
                failures.append("titre empty")
            if not checks['date_not_missing'].iloc[idx]:
                failures.append("date missing")
            if not checks['contenu_length'].iloc[idx]:
                failures.append("contenu too short")
            if not checks['url_valid'].iloc[idx]:
                failures.append("url invalid")
            logger.debug(f"    Row {idx}: {', '.join(failures)}")
    
    return pass_count, fail_count, failed_rows

def validate_and_log(df, source, date, min_pass_rate=0.9):
    """
    Validate dataframe and return pass/fail
    Pass rate must be >= min_pass_rate (default 90%)
    """
    pass_count, fail_count, failed_rows = run_quality_checks(df, source, date)
    
    total = pass_count + fail_count
    if total == 0:
        logger.error(f"No valid records found for {source}/{date}")
        return False
    
    pass_rate = pass_count / total
    
    if pass_rate >= min_pass_rate:
        logger.info(f"✓ Quality check PASSED for {source}/{date} ({pass_rate*100:.1f}%)")
        return True
    else:
        logger.error(f"✗ Quality check FAILED for {source}/{date} ({pass_rate*100:.1f}% < {min_pass_rate*100:.0f}%)")
        return False

def run_all_checks():
    """Legacy function for backward compatibility"""
    # Example: load all silver files and run checks
    silver_dir = os.path.join('datalake', 'silver')
    for root, dirs, files in os.walk(silver_dir):
        for file in files:
            if file.endswith('.parquet'):
                path = os.path.join(root, file)
                df = pd.read_parquet(path)
                checks = {
                    'titre': check_titre_not_empty(df),
                    'date': check_date_not_missing(df),
                    'contenu': check_contenu_length(df),
                    'url': check_url_starts_with_http(df)
                }
                failed = (~pd.DataFrame(checks)).any(axis=1)
                if failed.any():
                    logger.warning(f"Quality check failed in {path} for rows:")
                    logger.warning(df[failed][['titre', 'date', 'contenu', 'url']])
                else:
                    logger.info(f"All checks passed for {path}")
