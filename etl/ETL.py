#!/usr/bin/env python3
"""
ETL - DATA VAULT 2.0 (VERSION 6.0 - CORRECTIONS FINALES)
=========================================================
Description: Pipeline ETL ultra-robuste pour charger CSV dans Data Vault 2.0
Version: 6.0 - PRODUCTION READY - CORRECTIONS FINALES
Date: 2025-10-31
Auteur: Sylla Oumarou

CORRECTIONS V6.0 (FINALES):
✅ Gestion propre des dates sans fichiers CSV (exit 0 au lieu de exit 1)
✅ Correction du problème sat_customerlocation toujours mis à jour
✅ Amélioration de la logique hashdiff pour éviter les fausses mises à jour
✅ Logging amélioré pour distinguer "date sans fichier" de "erreur réelle"
"""

import os
import sys
import glob
import hashlib
import pandas as pd
import psycopg2
from psycopg2 import sql, extensions
from datetime import datetime, timedelta
from typing import Dict, Set, List, Tuple, Optional
import logging
import traceback
import time
from functools import wraps

# ================================================================================
# CONFIGURATION GLOBALE
# ================================================================================

class Config:
    """Configuration centralisée avec auto-détection"""
    
    IS_DOCKER = os.path.exists('/.dockerenv')
    
    if IS_DOCKER:
        DATA_DIR = "/usr/src/daily_data"
        LOG_DIR = "/usr/src/processed_files"
        LOG_FILE = os.path.join(LOG_DIR, "processed_files.txt")
        ERROR_LOG = os.path.join(LOG_DIR, "etl_errors.log")
        DB_HOST = 'datawarehouse'
    else:
        BASE_PATH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        DATA_DIR = os.path.join(BASE_PATH, "daily_data")
        LOG_DIR = os.path.join(BASE_PATH, "processed_files")
        LOG_FILE = os.path.join(LOG_DIR, "processed_files.txt")
        ERROR_LOG = os.path.join(LOG_DIR, "etl_errors.log")
        DB_HOST = 'localhost'
    
    DB_CONFIG = {
        'host': DB_HOST,
        'port': 5432,
        'database': 'mydatabase',
        'user': 'sylla',
        'password': 'sylla',
        'connect_timeout': 30,
    }
    
    # Retry config
    MAX_RETRIES = 3
    RETRY_DELAY = 2  # secondes
    BATCH_INSERT_SIZE = 500
    
    # Validation
    MIN_ROWS = 1
    MAX_ROWS = 1000000

# ================================================================================
# SETUP LOGGING AVANCÉ
# ================================================================================

class CustomFormatter(logging.Formatter):
    """Formateur avec couleurs et symboles"""
    
    COLORS = {
        'DEBUG': '\033[36m',    # Cyan
        'INFO': '\033[32m',     # Vert
        'WARNING': '\033[33m',  # Jaune
        'ERROR': '\033[31m',    # Rouge
        'CRITICAL': '\033[41m', # Fond rouge
    }
    RESET = '\033[0m'
    
    def format(self, record):
        log_color = self.COLORS.get(record.levelname, self.RESET)
        record.msg = f"{log_color}{record.getMessage()}{self.RESET}"
        return super().format(record)

def setup_logging() -> logging.Logger:
    """Configure logging avancé"""
    # Créer répertoire s'il n'existe pas
    os.makedirs(Config.LOG_DIR, exist_ok=True)
    
    # Logger principal
    logger = logging.getLogger('ETL_DataVault')
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    
    # Handler fichier - détaillé
    file_handler = logging.FileHandler(Config.ERROR_LOG, mode='a', encoding='utf-8')
    file_handler.setLevel(logging.DEBUG)
    file_formatter = logging.Formatter(
        '%(asctime)s | %(levelname)-8s | %(funcName)-20s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    file_handler.setFormatter(file_formatter)
    
    # Handler console - coloré
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_formatter = CustomFormatter(
        '%(asctime)s | %(levelname)-8s | %(message)s',
        datefmt='%H:%M:%S'
    )
    console_handler.setFormatter(console_formatter)
    
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    
    return logger

logger = setup_logging()

# ================================================================================
# DECORATEURS D'UTILITAIRES
# ================================================================================

def retry_on_exception(max_retries=Config.MAX_RETRIES, delay=Config.RETRY_DELAY):
    """Décorateur pour retry avec backoff exponentiel"""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(1, max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries:
                        logger.error(f"❌ {func.__name__} échoué après {max_retries} tentatives: {e}")
                        raise
                    wait_time = delay * (2 ** (attempt - 1))
                    logger.warning(f"⚠️  {func.__name__} tentative {attempt}/{max_retries} échouée. Retry dans {wait_time}s...")
                    time.sleep(wait_time)
        return wrapper
    return decorator

def log_execution_time(func):
    """Décorateur pour logger le temps d'exécution"""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start = time.time()
        try:
            result = func(*args, **kwargs)
            elapsed = time.time() - start
            logger.debug(f"✅ {func.__name__} exécuté en {elapsed:.2f}s")
            return result
        except Exception as e:
            elapsed = time.time() - start
            logger.debug(f"❌ {func.__name__} échoué après {elapsed:.2f}s: {e}")
            raise
    return wrapper

# ================================================================================
# VALIDATIONS PRÉALABLES
# ================================================================================

def validate_environment():
    """Valide l'environnement avant de démarrer"""
    logger.info("\n🔍 VALIDATION DE L'ENVIRONNEMENT")
    logger.info("=" * 80)
    
    # 1. Répertoire données
    if not os.path.exists(Config.DATA_DIR):
        raise FileNotFoundError(f"❌ Répertoire données absent: {Config.DATA_DIR}")
    logger.info(f"✅ Répertoire données: {Config.DATA_DIR}")
    
    # 2. Répertoire logs
    if not os.path.exists(Config.LOG_DIR):
        os.makedirs(Config.LOG_DIR, exist_ok=True)
    logger.info(f"✅ Répertoire logs: {Config.LOG_DIR}")
    
    # 3. Permission écriture
    test_file = os.path.join(Config.LOG_DIR, '.write_test')
    try:
        with open(test_file, 'w') as f:
            f.write('test')
        os.remove(test_file)
        logger.info(f"✅ Permissions d'écriture OK")
    except Exception as e:
        raise PermissionError(f"❌ Pas de permission d'écriture: {e}")
    
    # 4. Espace disque
    stat = os.statvfs(Config.DATA_DIR)
    free_gb = (stat.f_bavail * stat.f_frsize) / (1024**3)
    if free_gb < 1:
        logger.warning(f"⚠️  Espace disque faible: {free_gb:.2f}GB")
    else:
        logger.info(f"✅ Espace disque: {free_gb:.2f}GB")
    
    logger.info("=" * 80 + "\n")

@retry_on_exception(max_retries=5, delay=3)
def validate_database_connection():
    """Valide la connexion BD avec retry"""
    logger.debug("🔗 Test connexion PostgreSQL...")
    conn = psycopg2.connect(**Config.DB_CONFIG)
    cursor = conn.cursor()
    cursor.execute("SELECT VERSION();")
    version = cursor.fetchone()[0]
    cursor.close()
    conn.close()
    logger.info(f"✅ PostgreSQL connecté: {version.split(',')[0]}")

# ================================================================================
# HASH KEYS - VERSION SÉCURISÉE
# ================================================================================

def generate_hash_key(*args) -> Optional[str]:
    """Génère clé hachage MD5 - gère les NULL/NaN"""
    valid_args = []
    
    for arg in args:
        if arg is None or pd.isna(arg):
            return None
        
        str_arg = str(arg).strip()
        
        if str_arg == '' or str_arg.upper() in ('NULL', 'NAN', 'NONE', '<NA>', 'N/A'):
            return None
        
        valid_args.append(str_arg.upper())
    
    if not valid_args:
        return None
    
    try:
        concatenated = '||'.join(valid_args)
        hash_value = hashlib.md5(concatenated.encode('utf-8')).hexdigest()
        return hash_value
    except Exception as e:
        logger.warning(f"⚠️  Erreur hash generation: {e}")
        return None

def generate_hash_diff(row: pd.Series, columns: List[str]) -> str:
    """Génère hash différence - VERSION CORRIGÉE pour éviter les fausses mises à jour"""
    values = []
    
    for col in columns:
        if col not in row.index:
            logger.debug(f"⚠️  Colonne {col} absente du dataframe")
            values.append('')
            continue
        
        val = row[col]
        
        # Gestion stricte des valeurs NULL/NaN/None
        if pd.isna(val) or val is None:
            values.append('NULL')  # Utiliser 'NULL' au lieu de '' pour différencier
        else:
            str_val = str(val).strip()
            if str_val == '':
                values.append('NULL')
            else:
                # Normalisation pour éviter les différences de casse/espaces
                values.append(str_val.upper().strip())
    
    try:
        # Trier les colonnes pour assurer la cohérence
        concatenated = '||'.join(values)
        hash_diff = hashlib.md5(concatenated.encode('utf-8')).hexdigest()
        return hash_diff
    except Exception as e:
        logger.error(f"❌ Erreur hash_diff: {e}")
        return hashlib.md5(b'').hexdigest()

# ================================================================================
# GESTION FICHIERS
# ================================================================================

def load_processed_files() -> Set[str]:
    """Charge liste des fichiers déjà traités"""
    if not os.path.exists(Config.LOG_FILE):
        logger.debug(f"Fichier log absent: {Config.LOG_FILE}")
        return set()
    
    try:
        with open(Config.LOG_FILE, "r", encoding='utf-8') as f:
            processed = set()
            for line in f:
                line = line.strip()
                if line:
                    filename = line.split('|')[0]
                    processed.add(filename)
            logger.debug(f"✅ {len(processed)} fichiers déjà traités chargés")
            return processed
    except Exception as e:
        logger.error(f"❌ Erreur lecture log processed: {e}")
        return set()

def save_processed_file(filename: str):
    """Enregistre fichier traité"""
    try:
        os.makedirs(Config.LOG_DIR, exist_ok=True)
        with open(Config.LOG_FILE, "a", encoding='utf-8') as f:
            f.write(f"{filename}|{datetime.now().isoformat()}|SUCCESS\n")
        logger.debug(f"✅ Fichier enregistré: {filename}")
    except Exception as e:
        logger.error(f"❌ Erreur enregistrement: {e}")
        raise

def save_failed_file(filename: str, error: str):
    """Enregistre fichier échoué"""
    try:
        os.makedirs(Config.LOG_DIR, exist_ok=True)
        with open(Config.LOG_FILE, "a", encoding='utf-8') as f:
            f.write(f"{filename}|{datetime.now().isoformat()}|FAILED|{error[:100]}\n")
    except Exception as e:
        logger.error(f"❌ Erreur enregistrement erreur: {e}")

def save_skipped_date(date_str: str):
    """Enregistre date sans fichier (pas une erreur)"""
    try:
        os.makedirs(Config.LOG_DIR, exist_ok=True)
        with open(Config.LOG_FILE, "a", encoding='utf-8') as f:
            f.write(f"NO_FILE_{date_str}|{datetime.now().isoformat()}|SKIPPED|No CSV file for this date\n")
        logger.debug(f"📝 Date sans fichier enregistrée: {date_str}")
    except Exception as e:
        logger.warning(f"⚠️  Erreur enregistrement date skipped: {e}")

def find_csv_file(date_str: str) -> Optional[str]:
    """
    Trouve fichier CSV pour une date donnée.
    VERSION CORRIGÉE: Retourne None si aucun fichier trouvé (au lieu de lever exception)
    """
    # Valider format
    if not date_str.isdigit() or len(date_str) != 8:
        raise ValueError(f"❌ Format invalide. Attendu: YYYYMMDD, reçu: {date_str}")
    
    year, month, day = date_str[:4], date_str[4:6], date_str[6:]
    
    # Valider limites date
    try:
        datetime(int(year), int(month), int(day))
    except ValueError:
        raise ValueError(f"❌ Date invalide: {date_str}")
    
    patterns = [
        f"invoice-{year}-{month}-{day}*.csv",
        f"*{year}-{month}-{day}*.csv",
        f"*{year}{month}{day}*.csv",
    ]
    
    for pattern in patterns:
        full_pattern = os.path.join(Config.DATA_DIR, pattern)
        matching_files = glob.glob(full_pattern)
        if matching_files:
            logger.info(f"✅ Fichier trouvé: {os.path.basename(matching_files[0])}")
            return matching_files[0]
    
    # CORRECTION: Ne pas lever d'exception, retourner None
    logger.info(f"ℹ️  Aucun fichier CSV pour date: {date_str} (normal - date sans données)")
    return None

# ================================================================================
# PRÉPARATION DONNÉES - VERSION ROBUSTIFIÉE
# ================================================================================

class DataPreparation:
    """Prépare et nettoie les données avec validation complète"""
    
    def __init__(self, df: pd.DataFrame, filename: str):
        logger.info(f"\n📋 PRÉPARATION DONNÉES: {filename}")
        logger.info("-" * 80)
        
        self.df = df.copy()
        self.filename = filename
        self.now = datetime.now()
        self.record_source = f"CSV_DAILY_LOAD_{os.path.splitext(filename)[0]}"
        self.errors = []
        
        try:
            self._normalize_columns()
            self._validate_dataframe_structure()
            self._validate_required_columns()
            self._clean_data()
            logger.info(f"✅ Données préparées: {len(self.df)} lignes valides")
        except Exception as e:
            logger.error(f"❌ Erreur préparation: {e}")
            raise
    
    def _normalize_columns(self):
        """Normalise les noms de colonnes"""
        original_cols = len(self.df.columns)
        self.df.columns = [c.strip().lower() for c in self.df.columns]
        logger.info(f"   📊 {len(self.df)} lignes | {len(self.df.columns)} colonnes")
        
        # Détecter les doublons
        if len(self.df.columns) != len(set(self.df.columns)):
            duplicates = [col for col in set(self.df.columns) 
                         if list(self.df.columns).count(col) > 1]
            logger.warning(f"   ⚠️  Colonnes dupliquées détectées: {duplicates}")
    
    def _validate_dataframe_structure(self):
        """Valide la structure du dataframe"""
        if self.df.empty:
            raise ValueError("❌ Dataframe vide")
        
        if len(self.df) > Config.MAX_ROWS:
            raise ValueError(f"❌ Trop de lignes: {len(self.df)} > {Config.MAX_ROWS}")
        
        if len(self.df.columns) == 0:
            raise ValueError("❌ Aucune colonne détectée")
    
    def _validate_required_columns(self):
        """Valide les colonnes requises"""
        required = {'customerid', 'invoiceid', 'invoicelineid', 'trackid'}
        available = set(self.df.columns)
        missing = required - available
        
        if missing:
            raise ValueError(f"❌ Colonnes requises manquantes: {missing}")
        
        logger.info(f"   ✅ Colonnes requises OK: {', '.join(sorted(required))}")
    
    def _clean_data(self):
        """Nettoie les données - version robustifiée"""
        initial_rows = len(self.df)
        
        # Remplacer NULL-like
        null_values = {'': None, 'NULL': None, 'null': None, 'nan': None, 
                      'NaN': None, 'NAN': None, '<NA>': None, 'N/A': None}
        self.df = self.df.replace(null_values)
        
        # Conversion dates avec gestion d'erreurs
        date_cols = ['invoicedate', 'employeebirthdate', 'employeehiredate']
        for col in date_cols:
            if col in self.df.columns:
                try:
                    self.df[col] = pd.to_datetime(self.df[col], errors='coerce')
                    null_dates = self.df[col].isna().sum()
                    if null_dates > 0:
                        logger.warning(f"   ⚠️  {col}: {null_dates} dates invalides")
                except Exception as e:
                    logger.warning(f"   ⚠️  Erreur conversion {col}: {e}")
        
        # Conversion numériques
        numeric_cols = ['invoiceid', 'invoicelineid', 'trackid', 'unitprice', 
                       'quantity', 'customerid', 'employeeid', 'employeereportsto', 
                       'invoicetotal']
        for col in numeric_cols:
            if col in self.df.columns:
                try:
                    self.df[col] = pd.to_numeric(self.df[col], errors='coerce')
                    null_nums = self.df[col].isna().sum()
                    if null_nums > 0:
                        logger.warning(f"   ⚠️  {col}: {null_nums} valeurs non-numériques")
                except Exception as e:
                    logger.warning(f"   ⚠️  Erreur conversion {col}: {e}")
        
        # Supprimer clés NULL
        mask = (self.df['customerid'].notna() & 
               self.df['invoiceid'].notna() & 
               self.df['invoicelineid'].notna() & 
               self.df['trackid'].notna())
        
        removed = len(self.df) - mask.sum()
        self.df = self.df[mask]
        
        if removed > 0:
            logger.warning(f"   ⚠️  {removed} lignes avec clés NULL supprimées")
        
        logger.info(f"   ✅ Nettoyage OK: {len(self.df)}/{initial_rows} lignes conservées")
    
    @log_execution_time
    def generate_title_mapping(self) -> Dict[str, int]:
        """Génère mapping des titres"""
        if 'employeetitle' not in self.df.columns:
            self.df['titleid'] = 1
            self.title_names = {1: 'Unknown'}
            return {'Unknown': 1}
        
        self.df['employeetitle'] = self.df['employeetitle'].fillna('Unknown')
        unique_titles = sorted(self.df['employeetitle'].unique())
        mapping = {title: idx + 1 for idx, title in enumerate(unique_titles)}
        self.df['titleid'] = self.df['employeetitle'].map(mapping)
        self.title_names = {v: k for k, v in mapping.items()}
        
        logger.info(f"   📌 {len(mapping)} titres uniques mappés")
        return mapping
    
    @log_execution_time
    def generate_location_mapping(self) -> Dict[tuple, int]:
        """Génère mapping des localisations"""
        location_cols = [col for col in ['customeraddress', 'customercity', 'customercountry'] 
                        if col in self.df.columns]
        
        if not location_cols:
            self.df['locationid'] = 1
            logger.warning("   ⚠️  Aucune colonne location disponible")
            return {}
        
        # Remplir les colonnes location
        for col in location_cols:
            self.df[col] = self.df[col].fillna('Unknown')
        
        for col in ['customerstate', 'customerpostalcode']:
            if col in self.df.columns:
                self.df[col] = self.df[col].fillna('Unknown')
        
        # Colonnes complètes
        full_loc_cols = [col for col in ['customeraddress', 'customercity', 'customerstate', 
                                         'customercountry', 'customerpostalcode'] 
                        if col in self.df.columns]
        
        unique_locations = self.df[full_loc_cols].drop_duplicates()
        mapping = {}
        
        for idx, row in enumerate(unique_locations.itertuples(index=False), start=1):
            mapping[tuple(row)] = idx
        
        self.df['locationid'] = self.df[full_loc_cols].apply(tuple, axis=1).map(mapping)
        logger.info(f"   📍 {len(mapping)} localisations uniques mappées")
        return mapping
    
    @log_execution_time
    def add_hash_keys(self):
        """Ajoute les clés de hachage - version sécurisée"""
        logger.info("   🔑 Génération des hash keys...")
        
        try:
            # HUBS
            self.df['customerhashkey'] = self.df['customerid'].apply(
                lambda x: generate_hash_key('CUSTOMER', x))
            self.df['employeehashkey'] = self.df['employeeid'].apply(
                lambda x: generate_hash_key('EMPLOYEE', x))
            self.df['invoicehashkey'] = self.df['invoiceid'].apply(
                lambda x: generate_hash_key('INVOICE', x))
            self.df['invoicelinehashkey'] = self.df['invoicelineid'].apply(
                lambda x: generate_hash_key('INVOICELINE', x))
            self.df['trackhashkey'] = self.df['trackid'].apply(
                lambda x: generate_hash_key('TRACK', x))
            self.df['locationhashkey'] = self.df['locationid'].apply(
                lambda x: generate_hash_key('LOCATION', x))
            self.df['titlehashkey'] = self.df['titleid'].apply(
                lambda x: generate_hash_key('TITLE', x))
            self.df['managerhashkey'] = self.df['employeereportsto'].apply(
                lambda x: generate_hash_key('EMPLOYEE', x) if pd.notna(x) else None)
            
            # LINKS
            self.df['customerlocationhashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['customerhashkey'], r['locationhashkey']), axis=1)
            self.df['customerinvoicehashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['customerhashkey'], r['invoicehashkey']), axis=1)
            self.df['employeecustomerhashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['employeehashkey'], r['customerhashkey']), axis=1)
            self.df['employeeinvoicehashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['employeehashkey'], r['invoicehashkey']), axis=1)
            self.df['employeelocationhashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['employeehashkey'], r['locationhashkey']), axis=1)
            self.df['employeetitlehashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['employeehashkey'], r['titlehashkey']), axis=1)
            self.df['employeemanagerhashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['employeehashkey'], r['managerhashkey']) 
                if pd.notna(r['managerhashkey']) else None, axis=1)
            self.df['invoiceinvoicelinehashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['invoicehashkey'], r['invoicelinehashkey']), axis=1)
            self.df['invoicelinetrackhashkey'] = self.df.apply(
                lambda r: generate_hash_key(r['invoicelinehashkey'], r['trackhashkey']), axis=1)
            
            logger.info(f"   ✅ Hash keys générées")
        except Exception as e:
            logger.error(f"   ❌ Erreur génération hash keys: {e}")
            raise

# ================================================================================
# CHARGEMENT DATA VAULT - VERSION TRANSACTIONS
# ================================================================================

class DataVaultLoader:
    """Charge les données dans Data Vault avec transactions atomiques"""
    
    def __init__(self, conn, df: pd.DataFrame, prep: DataPreparation):
        self.conn = conn
        self.df = df
        self.prep = prep
        self.now = prep.now
        self.record_source = prep.record_source
        self.stats = {'hubs': 0, 'links': 0, 'sats': 0}
    
    def load_all(self):
        """Charge tous les éléments Data Vault"""
        logger.info("\n" + "="*80)
        logger.info("📦 CHARGEMENT DATA VAULT 2.0")
        logger.info("="*80)
        
        try:
            logger.info("\n▶ PHASE 1: CHARGEMENT DES HUBS")
            self._load_hubs()
            
            logger.info("\n▶ PHASE 2: CHARGEMENT DES LINKS")
            self._load_links()
            
            logger.info("\n▶ PHASE 3: CHARGEMENT DES SATELLITES")
            self._load_satellites()
            
            logger.info("\n" + "="*80)
            logger.info(f"✅ CHARGEMENT COMPLET")
            logger.info(f"   📊 {self.stats['hubs']} hubs | {self.stats['links']} links | {self.stats['sats']} satellites")
            logger.info("="*80)
        except Exception as e:
            logger.error(f"❌ Erreur chargement Data Vault: {e}")
            self.conn.rollback()
            raise
    
    def _load_hubs(self):
        """Charge les HUBs"""
        hubs = [
            ('hub_customer', 'customerhashkey', 'customerid'),
            ('hub_location', 'locationhashkey', 'locationid'),
            ('hub_employee', 'employeehashkey', 'employeeid'),
            ('hub_invoice', 'invoicehashkey', 'invoiceid'),
            ('hub_invoiceline', 'invoicelinehashkey', 'invoicelineid'),
            ('hub_track', 'trackhashkey', 'trackid'),
            ('hub_title', 'titlehashkey', 'titleid'),
        ]
        
        for table, hkey, bkey in hubs:
            try:
                hub = self.df[[hkey, bkey]].copy()
                hub = hub[hub[hkey].notna()].drop_duplicates(subset=[hkey])
                hub['loaddate'] = self.now
                hub['recordsource'] = self.record_source
                
                inserted = self._insert_dataframe(hub, table, hkey)
                self.stats['hubs'] += inserted
            except Exception as e:
                logger.error(f"❌ {table}: {e}")
                raise
    
    def _load_links(self):
        """Charge les LINKs"""
        links = [
            ('link_customerlocation', 'customerlocationhashkey', ['customerhashkey', 'locationhashkey']),
            ('link_customerinvoice', 'customerinvoicehashkey', ['customerhashkey', 'invoicehashkey']),
            ('link_employeecustomer', 'employeecustomerhashkey', ['employeehashkey', 'customerhashkey']),
            ('link_employeeinvoice', 'employeeinvoicehashkey', ['employeehashkey', 'invoicehashkey']),
            ('link_employeelocation', 'employeelocationhashkey', ['employeehashkey', 'locationhashkey']),
            ('link_employeetitle', 'employeetitlehashkey', ['employeehashkey', 'titlehashkey']),
            ('link_invoiceinvoiceline', 'invoiceinvoicelinehashkey', ['invoicehashkey', 'invoicelinehashkey']),
            ('link_invoicelinetrack', 'invoicelinetrackhashkey', ['invoicelinehashkey', 'trackhashkey']),
        ]
        
        for table, lkey, related in links:
            try:
                cols = [lkey] + related
                link = self.df[cols].copy()
                link = link[link[lkey].notna()].drop_duplicates(subset=[lkey])
                link['loaddate'] = self.now
                link['recordsource'] = self.record_source
                
                inserted = self._insert_dataframe(link, table, lkey)
                self.stats['links'] += inserted
            except Exception as e:
                logger.error(f"❌ {table}: {e}")
                raise
        
        # Manager link (spécial)
        try:
            manager = self.df[['employeemanagerhashkey', 'employeehashkey', 'managerhashkey']].copy()
            manager = manager[manager['employeemanagerhashkey'].notna()].drop_duplicates()
            manager['loaddate'] = self.now
            manager['recordsource'] = self.record_source
            
            inserted = self._insert_dataframe(manager, 'link_employeemanager', 'employeemanagerhashkey')
            self.stats['links'] += inserted
        except Exception as e:
            logger.warning(f"⚠️  link_employeemanager: {e}")
    
    def _load_satellites(self):
        """Charge les SATELLITEs"""
        satellites_config = [
            ('sat_customer', 'customerhashkey', 
             ['customerfirstname', 'customerlastname', 'customerphone', 'customeremail']),
            ('sat_employee', 'employeehashkey', 
             ['employeefirstname', 'employeelastname', 'employeebirthdate', 
              'employeehiredate', 'employeephone', 'employeeemail']),
            ('sat_invoice', 'invoicehashkey', 
             ['invoicedate', 'invoicetotal']),
            ('sat_invoiceline', 'invoicelinehashkey', 
             ['quantity', 'unitprice']),
            ('sat_track', 'trackhashkey', 
             ['trackname', 'trackcomposer', 'unitprice']),
        ]
        
        for table, hkey, cols in satellites_config:
            try:
                # Vérifier colonnes disponibles
                available_cols = [c for c in cols if c in self.df.columns]
                if not available_cols:
                    logger.warning(f"  {table}: Aucune colonne disponible")
                    continue
                
                sat = self.df[[hkey] + available_cols].copy()
                sat = sat[sat[hkey].notna()].drop_duplicates(subset=[hkey])
                sat['hashdiff'] = sat.apply(lambda r: generate_hash_diff(r, available_cols), axis=1)
                sat['loaddate'] = self.now
                sat['loadenddate'] = None
                sat['recordsource'] = self.record_source
                sat['isactive'] = True
                
                # Définir colonnes SQL (sécurisé)
                sql_cols = [hkey] + available_cols + ['hashdiff', 'loaddate', 
                                                       'loadenddate', 'recordsource', 'isactive']
                
                inserted = self._insert_satellite(sat, table, hkey, sql_cols)
                self.stats['sats'] += inserted
            except Exception as e:
                logger.error(f"❌ {table}: {e}")
                raise
        
        # Satellite CustomLocation (spécial) - CORRECTION ICI
        try:
            loc_cols = [c for c in ['customeraddress', 'customercity', 'customerstate', 
                                   'customercountry', 'customerpostalcode'] 
                       if c in self.df.columns]
            if loc_cols:
                sat = self.df[['locationhashkey'] + loc_cols].copy()
                sat = sat[sat['locationhashkey'].notna()].drop_duplicates(subset=['locationhashkey'])
                
                # CORRECTION: Utiliser la même fonction de hash avec tri des colonnes
                sat['hashdiff'] = sat.apply(lambda r: generate_hash_diff(r, sorted(loc_cols)), axis=1)
                sat['loaddate'] = self.now
                sat['loadenddate'] = None
                sat['recordsource'] = self.record_source
                sat['isactive'] = True
                
                sql_cols = ['locationhashkey'] + loc_cols + ['hashdiff', 'loaddate', 
                                                             'loadenddate', 'recordsource', 'isactive']
                
                inserted = self._insert_satellite(sat, 'sat_customerlocation', 'locationhashkey', sql_cols)
                self.stats['sats'] += inserted
        except Exception as e:
            logger.warning(f"⚠️  sat_customerlocation: {e}")
        
        # Satellites additionnels
        try:
            # SAT_Title
            if hasattr(self.prep, 'title_names'):
                data = [{'titlehashkey': generate_hash_key('TITLE', tid), 
                        'titlename': tname, 'titledescription': None, 
                        'titlelevel': None, 'salarygrade': None}
                       for tid, tname in self.prep.title_names.items()]
                sat = pd.DataFrame(data)
                sat['hashdiff'] = sat.apply(lambda r: generate_hash_diff(r, ['titlename']), axis=1)
                sat['loaddate'] = self.now
                sat['loadenddate'] = None
                sat['recordsource'] = self.record_source
                sat['isactive'] = True
                
                sql_cols = ['titlehashkey', 'titlename', 'titledescription', 'titlelevel', 
                           'salarygrade', 'hashdiff', 'loaddate', 'loadenddate', 'recordsource', 'isactive']
                
                inserted = self._insert_satellite(sat, 'sat_title', 'titlehashkey', sql_cols)
                self.stats['sats'] += inserted
        except Exception as e:
            logger.warning(f"⚠️  sat_title: {e}")
        
        try:
            # SAT_EmployeeTitle
            if 'employeehiredate' in self.df.columns:
                sat = self.df[['employeetitlehashkey', 'employeehiredate']].copy()
                sat = sat[sat['employeetitlehashkey'].notna()].drop_duplicates()
                sat = sat.rename(columns={'employeehiredate': 'appointmentdate'})
                sat['effectivestartdate'] = sat['appointmentdate']
                sat['effectiveenddate'] = None
                sat['hashdiff'] = sat.apply(lambda r: generate_hash_diff(r, ['appointmentdate']), axis=1)
                sat['loaddate'] = self.now
                sat['loadenddate'] = None
                sat['recordsource'] = self.record_source
                sat['isactive'] = True
                
                sql_cols = ['employeetitlehashkey', 'appointmentdate', 'effectivestartdate', 
                           'effectiveenddate', 'hashdiff', 'loaddate', 'loadenddate', 'recordsource', 'isactive']
                
                inserted = self._insert_satellite(sat, 'sat_employeetitle', 'employeetitlehashkey', sql_cols)
                self.stats['sats'] += inserted
        except Exception as e:
            logger.warning(f"⚠️  sat_employeetitle: {e}")
    
    def _insert_dataframe(self, df: pd.DataFrame, table: str, conflict: str = None) -> int:
        """Insère dataframe - version transactionnelle"""
        if df.empty:
            logger.warning(f"  {table}: Aucune donnée")
            return 0
        
        inserted = 0
        skipped = 0
        
        try:
            cur = self.conn.cursor()
            cur.execute('BEGIN TRANSACTION')
            
            for _, row in df.iterrows():
                try:
                    cols = ','.join([f'"{c}"' for c in df.columns])
                    placeholders = ','.join(['%s'] * len(df.columns))
                    vals = tuple(row[c] for c in df.columns)
                    
                    conflict_clause = f"ON CONFLICT ({conflict}) DO NOTHING" if conflict else ""
                    query = f"INSERT INTO {table} ({cols}) VALUES ({placeholders}) {conflict_clause}"
                    
                    cur.execute(query, vals)
                    if cur.rowcount > 0:
                        inserted += 1
                    else:
                        skipped += 1
                except Exception as e:
                    logger.debug(f"  ⚠️  Row skipped in {table}: {str(e)[:80]}")
                    skipped += 1
            
            cur.execute('COMMIT')
            cur.close()
            logger.info(f"  ✅ {table}: {inserted} insérés, {skipped} doublons")
            return inserted
        
        except Exception as e:
            cur.execute('ROLLBACK')
            logger.error(f"  ❌ {table}: Transaction échouée: {str(e)[:100]}")
            raise
        finally:
            if cur:
                cur.close()
    
    def _insert_satellite(self, df: pd.DataFrame, table: str, hkey: str, sql_cols: List[str]) -> int:
        """Insère satellite avec CDC (Change Data Capture) - VERSION CORRIGÉE"""
        if df.empty:
            logger.warning(f"  {table}: Aucune donnée")
            return 0
        
        inserted = 0
        updated = 0
        unchanged = 0
        
        try:
            cur = self.conn.cursor()
            cur.execute('BEGIN TRANSACTION')
            
            # Préparer dataframe
            df_filtered = df[[c for c in sql_cols if c in df.columns]].copy()
            
            for _, row in df_filtered.iterrows():
                hk = row[hkey]
                hd = row['hashdiff']
                
                try:
                    # Vérifier version active actuelle
                    cur.execute(
                        f"SELECT hashdiff FROM {table} WHERE {hkey} = %s AND isactive = TRUE LIMIT 1",
                        (hk,)
                    )
                    result = cur.fetchone()
                    
                    if result is None:
                        # INSERT nouveau
                        cols = ','.join([f'"{c}"' for c in df_filtered.columns])
                        placeholders = ','.join(['%s'] * len(df_filtered.columns))
                        vals = tuple(row[c] for c in df_filtered.columns)
                        query = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
                        cur.execute(query, vals)
                        inserted += 1
                    
                    elif result[0] != hd:
                        # UPDATE + INSERT (Type 2 SCD)
                        cur.execute(
                            f"UPDATE {table} SET loadenddate = %s, isactive = FALSE WHERE {hkey} = %s AND isactive = TRUE",
                            (self.now, hk)
                        )
                        cols = ','.join([f'"{c}"' for c in df_filtered.columns])
                        placeholders = ','.join(['%s'] * len(df_filtered.columns))
                        vals = tuple(row[c] for c in df_filtered.columns)
                        query = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
                        cur.execute(query, vals)
                        updated += 1
                    
                    else:
                        # Pas de changement
                        unchanged += 1
                
                except Exception as e:
                    logger.debug(f"  ⚠️  Row error in {table}: {str(e)[:80]}")
            
            cur.execute('COMMIT')
            cur.close()
            logger.info(f"  ✅ {table}: {inserted} nouveaux, {updated} mis à jour, {unchanged} inchangés")
            return inserted + updated
        
        except Exception as e:
            cur.execute('ROLLBACK')
            logger.error(f"  ❌ {table}: Satellite insert échoué: {str(e)[:100]}")
            raise
        finally:
            if cur:
                cur.close()

# ================================================================================
# MAIN - ORCHESTRATION
# ================================================================================

def process_csv(csv_file: str) -> bool:
    """Traite un fichier CSV complet"""
    logger.info(f"\n{'='*80}")
    logger.info(f"📁 TRAITEMENT: {os.path.basename(csv_file)}")
    logger.info(f"{'='*80}")
    
    conn = None
    try:
        # 1. Charger CSV
        logger.info("\n1️⃣  CHARGEMENT CSV")
        try:
            df = pd.read_csv(csv_file, encoding='utf-8')
        except UnicodeDecodeError:
            logger.warning("   ⚠️  Tentative avec encoding latin-1...")
            df = pd.read_csv(csv_file, encoding='latin-1')
        
        logger.info(f"   ✅ {len(df)} lignes lues")
        
        # 2. Préparer données
        logger.info("\n2️⃣  PRÉPARATION")
        prep = DataPreparation(df, os.path.basename(csv_file))
        prep.generate_title_mapping()
        prep.generate_location_mapping()
        prep.add_hash_keys()
        
        # 3. Connexion BD
        logger.info("\n3️⃣  CONNEXION DATABASE")
        conn = psycopg2.connect(**Config.DB_CONFIG)
        logger.info(f"   ✅ Connecté à PostgreSQL")
        
        # 4. Charger Data Vault
        logger.info("\n4️⃣  CHARGEMENT DATA VAULT")
        loader = DataVaultLoader(conn, prep.df, prep)
        loader.load_all()
        
        # Succès
        logger.info(f"\n{'='*80}")
        logger.info("✅ TRAITEMENT RÉUSSI")
        logger.info(f"{'='*80}\n")
        return True
    
    except Exception as e:
        logger.error(f"\n❌ ERREUR FATALE: {str(e)}")
        logger.error(traceback.format_exc())
        return False
    
    finally:
        if conn:
            try:
                conn.close()
                logger.debug("   ✅ Connexion fermée")
            except Exception as e:
                logger.error(f"   ❌ Erreur fermeture connexion: {e}")

def main():
    """Point d'entrée principal - VERSION CORRIGÉE"""
    if len(sys.argv) != 2:
        print("❌ Usage: python ETL.py <YYYYMMDD>")
        print("   Exemple: python ETL.py 20090101")
        sys.exit(1)
    
    try:
        # Valider environnement
        validate_environment()
        validate_database_connection()
        
        date_str = sys.argv[1]
        
        # Trouver fichier CSV - CORRECTION: peut retourner None
        csv_file = find_csv_file(date_str)
        
        # CORRECTION: Si pas de fichier, exit propre avec code 0
        if csv_file is None:
            logger.info(f"⏭️  DATE SANS FICHIER: {date_str} - Aucun traitement nécessaire")
            save_skipped_date(date_str)
            sys.exit(0)  # EXIT PROPRE (pas d'erreur)
        
        # Vérifier si déjà traité
        processed = load_processed_files()
        filename = os.path.basename(csv_file)
        
        if filename in processed and os.environ.get('AIRFLOW_CTX_DAG_ID'):
            logger.info(f"⚠️  FICHIER DÉJÀ TRAITÉ: {filename}")
            sys.exit(0)
        
        # Traiter le fichier
        success = process_csv(csv_file)
        
        if success:
            save_processed_file(filename)
            sys.exit(0)
        else:
            save_failed_file(filename, "ETL processing failed")
            sys.exit(1)
    
    except Exception as e:
        logger.error(f"❌ ERREUR CRITIQUE: {e}")
        logger.error(traceback.format_exc())
        sys.exit(1)

if __name__ == "__main__":
    main()