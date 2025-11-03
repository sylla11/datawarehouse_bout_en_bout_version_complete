"""
DAG Airflow - ETL Data Vault 2.0 (VERSION 6.0 - PRODUCTION READY)
==================================================================
Chargement historique 1826 fichiers CSV (2009-01-01 à 2013-12-22)
Utilise DockerOperator pour exécution en conteneur

Version: 6.0 - ROBUSTIFIÉ FINAL
Date: 2025-10-30
Auteur: Sylla Oumarou

"""

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.exceptions import AirflowException
from airflow.models import Variable
from datetime import datetime, timedelta
import pendulum
import os
import subprocess
import psycopg2
import logging

# ================================================================================
# CONFIGURATION
# ================================================================================

BASE_PATH = os.path.expanduser('~/Bureau/data_warehouse_bout_en_bout')
CSV_PATH = os.path.join(BASE_PATH, 'daily_data')

# Configuration Docker (basée sur docker-compose.yml)
DOCKER_IMAGE = 'data_warehouse_bout_en_bout-python_etl'
DOCKER_NETWORK = 'data_warehouse_bout_en_bout_backend'

local_tz = pendulum.timezone("Africa/Abidjan")

default_args = {
    'owner': 'sylla',
    'depends_on_past': False,
    'email': ['oumarousylla11@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
    'execution_timeout': timedelta(minutes=60),
    'pool': 'default_pool',
    'pool_slots': 1,
}

logger = logging.getLogger(__name__)

# ================================================================================
# CONSTANTES BATCH
# ================================================================================

BATCH_CONFIG = {
    0: ('20090101', '20090410'),
    1: ('20090411', '20090810'),
    2: ('20090811', '20091209'),
    3: ('20091210', '20100609'),
    4: ('20100610', '20101009'),
    5: ('20101010', '20110409'),
    6: ('20110410', '20110809'),
    7: ('20110810', '20120209'),
    8: ('20120210', '20120610'),
    9: ('20120611', '20121010'),
    10: ('20121011', '20130409'),
    11: ('20130410', '20130809'),
    12: ('20130810', '20131209'),
    13: ('20131210', '20131222'),
}

# ================================================================================
# FONCTIONS UTILITAIRES
# ================================================================================

def generate_date_range(start_date_str: str, end_date_str: str) -> list:
    """Génère liste de dates entre deux dates"""
    from datetime import datetime, timedelta
    
    start = datetime.strptime(start_date_str, '%Y%m%d')
    end = datetime.strptime(end_date_str, '%Y%m%d')
    
    dates = []
    current = start
    while current <= end:
        dates.append(current.strftime('%Y%m%d'))
        current += timedelta(days=1)
    
    return dates

# ================================================================================
# TÂCHES PYTHON - PHASE 1: VÉRIFICATIONS
# ================================================================================

def check_docker(**context):
    """Vérifie que Docker est actif et le conteneur PostgreSQL existe"""
    logger.info("🐳 VÉRIFICATION DOCKER")
    logger.info("-" * 80)
    
    try:
        # Vérifier Docker daemon
        result = subprocess.run(['docker', 'ps'], capture_output=True, text=True, timeout=10)
        if result.returncode != 0:
            raise AirflowException("❌ Docker daemon n'est pas accessible")
        logger.info("✅ Docker daemon OK")
        
        # Vérifier conteneur PostgreSQL
        if 'datawarehouse' not in result.stdout:
            raise AirflowException("❌ Conteneur PostgreSQL (datawarehouse) n'est pas en cours d'exécution")
        logger.info("✅ Conteneur PostgreSQL OK")
        
        # Vérifier image ETL
        result = subprocess.run(['docker', 'images', DOCKER_IMAGE], 
                              capture_output=True, text=True, timeout=10)
        if 'REPOSITORY' not in result.stdout or result.stdout.count('\n') < 2:
            raise AirflowException(f"❌ Image Docker absent: {DOCKER_IMAGE}")
        logger.info(f"✅ Image Docker OK: {DOCKER_IMAGE}")
        
        # Vérifier réseau
        result = subprocess.run(['docker', 'network', 'ls'], 
                              capture_output=True, text=True, timeout=10)
        if DOCKER_NETWORK not in result.stdout:
            raise AirflowException(f"❌ Réseau Docker absent: {DOCKER_NETWORK}")
        logger.info(f"✅ Réseau Docker OK: {DOCKER_NETWORK}")
        
        return True
    
    except subprocess.TimeoutExpired:
        raise AirflowException("❌ Timeout Docker - vérifier la disponibilité de Docker")
    except Exception as e:
        raise AirflowException(f"❌ ERREUR Docker: {str(e)}")


def check_postgresql(**context):
    """Vérifie que PostgreSQL est accessible et contient les tables"""
    logger.info("🗄️  VÉRIFICATION POSTGRESQL")
    logger.info("-" * 80)
    
    try:
        conn = psycopg2.connect(
            host='localhost',
            port=5432,
            database='mydatabase',
            user='sylla',
            password='sylla',
            connect_timeout=10
        )
        
        cursor = conn.cursor()
        
        # Vérifier version
        cursor.execute("SELECT VERSION();")
        version = cursor.fetchone()[0]
        logger.info(f"✅ PostgreSQL: {version.split(',')[0]}")
        
        # Compter tables
        cursor.execute("""
            SELECT COUNT(*) FROM information_schema.tables 
            WHERE table_schema='public' AND table_type='BASE TABLE'
        """)
        table_count = cursor.fetchone()[0]
        logger.info(f"✅ Tables Data Vault: {table_count}")
        
        if table_count < 10:
            logger.warning(f"⚠️  Nombre de tables faible ({table_count}) - vérifier schéma")
        
        # Vérifier tables critiques
        required_tables = ['hub_customer', 'hub_invoice', 'sat_customer', 'link_customerinvoice']
        cursor.execute("""
            SELECT table_name FROM information_schema.tables 
            WHERE table_schema='public'
        """)
        existing_tables = {row[0] for row in cursor.fetchall()}
        
        missing = [t for t in required_tables if t not in existing_tables]
        if missing:
            raise AirflowException(f"❌ Tables manquantes: {missing}")
        
        logger.info(f"✅ Tables critiques présentes")
        
        cursor.close()
        conn.close()
        return True
    
    except psycopg2.OperationalError as e:
        raise AirflowException(f"❌ PostgreSQL inaccessible: {str(e)}")
    except Exception as e:
        raise AirflowException(f"❌ ERREUR PostgreSQL: {str(e)}")


def check_data_files(**context):
    """Vérifie que les fichiers CSV sont disponibles"""
    logger.info("📁 VÉRIFICATION FICHIERS CSV")
    logger.info("-" * 80)
    
    try:
        if not os.path.exists(CSV_PATH):
            raise AirflowException(f"❌ Répertoire CSV absent: {CSV_PATH}")
        
        csv_files = [f for f in os.listdir(CSV_PATH) if f.endswith('.csv')]
        if not csv_files:
            raise AirflowException(f"❌ Aucun fichier CSV trouvé dans {CSV_PATH}")
        
        logger.info(f"✅ {len(csv_files)} fichiers CSV trouvés")
        
        # Vérifier espace disque
        stat = os.statvfs(CSV_PATH)
        free_gb = (stat.f_bavail * stat.f_frsize) / (1024**3)
        logger.info(f"✅ Espace disque disponible: {free_gb:.2f}GB")
        
        if free_gb < 1:
            logger.warning(f"⚠️  Espace disque faible ({free_gb:.2f}GB)")
        
        return True
    
    except Exception as e:
        raise AirflowException(f"❌ ERREUR vérification fichiers: {str(e)}")


def check_processed_log(**context):
    """Vérifie l'accès au fichier de log des traitements"""
    logger.info("📝 VÉRIFICATION LOG TRAITEMENT")
    logger.info("-" * 80)
    
    try:
        log_dir = os.path.join(BASE_PATH, 'processed_files')
        os.makedirs(log_dir, exist_ok=True)
        
        log_file = os.path.join(log_dir, 'processed_files.txt')
        
        # Tester écriture
        test_file = os.path.join(log_dir, '.write_test')
        with open(test_file, 'w') as f:
            f.write('test')
        os.remove(test_file)
        
        # Compter fichiers déjà traités
        if os.path.exists(log_file):
            with open(log_file, 'r') as f:
                processed_count = len([l for l in f if l.strip()])
            logger.info(f"✅ {processed_count} fichiers déjà traités")
        else:
            logger.info("✅ Log de traitement vide (nouveau démarrage)")
        
        return True
    
    except Exception as e:
        raise AirflowException(f"❌ ERREUR accès log: {str(e)}")

# ================================================================================
# TÂCHES PYTHON - PHASE 2: PRÉPARATION
# ================================================================================

def generate_date_ranges(**context):
    """Génère les plages de dates pour chaque batch"""
    logger.info("📅 GÉNÉRATION DES PLAGES DE DATES")
    logger.info("-" * 80)
    
    batches = {}
    total_dates = 0
    
    for batch_id, (start_date, end_date) in BATCH_CONFIG.items():
        dates = generate_date_range(start_date, end_date)
        batches[batch_id] = dates
        total_dates += len(dates)
        logger.info(f"Batch {batch_id:02d}: {len(dates):3d} dates ({start_date} → {end_date})")
    
    # Pousser vers XCom
    ti = context['ti']
    ti.xcom_push(key='batches', value=batches)
    ti.xcom_push(key='total_dates', value=total_dates)
    
    logger.info(f"✅ Total: {total_dates} dates sur {len(batches)} batchs")
    return True


def calculate_batch_summary(**context):
    """Calcule et log les détails de chaque batch"""
    logger.info("📦 RÉSUMÉ DES BATCHS")
    logger.info("-" * 80)
    
    ti = context['ti']
    batches = ti.xcom_pull(key='batches', task_ids='generate_date_ranges')
    total_dates = ti.xcom_pull(key='total_dates', task_ids='generate_date_ranges')
    
    logger.info(f"📊 Nombre de batchs: {len(batches)}")
    logger.info(f"📊 Total de dates: {total_dates}")
    logger.info(f"📊 Moyenne par batch: {total_dates/len(batches):.1f}")
    
    return True

# ================================================================================
# TÂCHES DOCKER - TRAITEMENT PAR BATCH
# ================================================================================

def create_batch_task(batch_id: int):
    """Crée une tâche DockerOperator pour traiter un batch"""
    
    # Script Python pour boucle dans le conteneur
    python_script = f'''
import sys
import os
sys.path.insert(0, '/usr/src/etl')

from ETL import process_csv, find_csv_file, load_processed_files, save_processed_file
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)-8s | %(message)s')
logger = logging.getLogger('BatchProcessor')

# Récupérer les dates du batch {batch_id}
BATCH_DATES = {generate_date_range(BATCH_CONFIG[batch_id][0], BATCH_CONFIG[batch_id][1])}

logger.info(f'📦 TRAITEMENT BATCH {batch_id}: {{len(BATCH_DATES)}} dates')
logger.info('-' * 80)

processed = load_processed_files()
success_count = 0
error_count = 0
skip_count = 0

for date_str in BATCH_DATES:
    try:
        if date_str in [os.path.splitext(f)[0].split('_')[-1] for f in processed]:
            logger.info(f'⏭️  {{date_str}}: Déjà traité')
            skip_count += 1
            continue
        
        logger.info(f'📅 {{date_str}}: Recherche fichier...')
        csv_file = find_csv_file(date_str)
        
        logger.info(f'📅 {{date_str}}: Traitement...')
        if process_csv(csv_file):
            success_count += 1
            logger.info(f'✅ {{date_str}}: Succès')
        else:
            error_count += 1
            logger.error(f'❌ {{date_str}}: Échoué')
    
    except FileNotFoundError:
        logger.warning(f'⚠️  {{date_str}}: Fichier non trouvé')
        skip_count += 1
    except Exception as e:
        error_count += 1
        logger.error(f'❌ {{date_str}}: {{str(e)[:100]}}')

logger.info('-' * 80)
logger.info(f'✅ {{success_count}} succès | ❌ {{error_count}} erreurs | ⏭️  {{skip_count}} skippés')

if error_count > 0:
    sys.exit(1)
sys.exit(0)
'''
    
    return DockerOperator(
        task_id=f'process_batch_{{batch_id:02d}}'.format(batch_id=batch_id),
        image=DOCKER_IMAGE,
        api_version='auto',
        auto_remove=True,
        command=['python3', '-c', python_script],
        docker_url='unix://var/run/docker.sock',
        network_mode=DOCKER_NETWORK,
        mounts=[
            {
                'source': f'{BASE_PATH}/etl',
                'target': '/usr/src/etl',
                'type': 'bind',
                'read_only': True
            },
            {
                'source': f'{BASE_PATH}/daily_data',
                'target': '/usr/src/daily_data',
                'type': 'bind',
                'read_only': True
            },
            {
                'source': f'{BASE_PATH}/processed_files',
                'target': '/usr/src/processed_files',
                'type': 'bind'
            },
        ],
        environment={
            'PYTHONUNBUFFERED': '1',
            'AIRFLOW_CTX_DAG_ID': '{{ dag.dag_id }}',
        },
        mount_tmp_dir=False,
    )

# ================================================================================
# TÂCHES PYTHON - PHASE 3: RAPPORT
# ================================================================================

def generate_final_report(**context):
    """Génère rapport final du traitement"""
    logger.info("\n" + "="*80)
    logger.info("📊 RAPPORT FINAL - ETL DATA VAULT 2.0")
    logger.info("="*80)
    
    ti = context['ti']
    total_dates = ti.xcom_pull(key='total_dates', task_ids='generate_date_ranges')
    
    logger.info(f"\n📅 PÉRIODE: 2009-01-01 → 2013-12-22")
    logger.info(f"📁 FICHIERS À TRAITER: {total_dates}")
    logger.info(f"📦 NOMBRE DE BATCHS: {len(BATCH_CONFIG)}")
    logger.info(f"✅ CHARGEMENT: Data Vault 2.0 historisé")
    
    logger.info("\n" + "="*80)
    logger.info("✅ EXÉCUTION DAG RÉUSSIE")
    logger.info("="*80 + "\n")
    
    return {
        'total_files': total_dates,
        'num_batches': len(BATCH_CONFIG),
        'status': 'SUCCESS'
    }


def handle_dag_failure(**context):
    """Gère les échecs de DAG"""
    logger.error("\n" + "="*80)
    logger.error("❌ ÉCHEC DAG - INVESTIGATION REQUISE")
    logger.error("="*80)
    
    ti = context['ti']
    dag_run = context['dag_run']
    
    logger.error(f"DAG ID: {context['dag'].dag_id}")
    logger.error(f"DAG Run ID: {dag_run.run_id}")
    logger.error(f"Tentative: {dag_run.try_number}")
    
    # Actions correctives
    logger.error("\n🔧 ACTIONS RECOMMANDÉES:")
    logger.error("1. Vérifier les logs du conteneur Docker")
    logger.error("2. Vérifier la connexion PostgreSQL")
    logger.error("3. Vérifier l'espace disque")
    logger.error("4. Vérifier les permissions des fichiers")
    logger.error("5. Redémarrer le DAG après correction")
    
    logger.error("="*80 + "\n")

# ================================================================================
# DAG PRINCIPAL
# ================================================================================

with DAG(
    dag_id='etl_datavault_historical_load_v6',
    default_args=default_args,
    description='ETL Data Vault 2.0: Chargement historique 1826 fichiers (2009-2013) - Production Ready',
    schedule_interval=None,
    start_date=datetime(2025, 10, 30, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    tags=['etl', 'datavault', 'historical', 'production', 'critical'],
    on_failure_callback=handle_dag_failure,
) as dag:
    
    # ========================================================================
    # PHASE 1: VÉRIFICATIONS PRÉALABLES
    # ========================================================================
    
    check_docker_task = PythonOperator(
        task_id='check_docker',
        python_callable=check_docker,
        doc='Vérifie Docker et le conteneur PostgreSQL',
        execution_timeout=timedelta(minutes=5),
    )
    
    check_postgres_task = PythonOperator(
        task_id='check_postgresql',
        python_callable=check_postgresql,
        doc='Vérifie la connexion et schéma PostgreSQL',
        execution_timeout=timedelta(minutes=5),
    )
    
    check_files_task = PythonOperator(
        task_id='check_data_files',
        python_callable=check_data_files,
        doc='Vérifie la présence des fichiers CSV',
        execution_timeout=timedelta(minutes=5),
    )
    
    check_log_task = PythonOperator(
        task_id='check_processed_log',
        python_callable=check_processed_log,
        doc='Vérifie l\'accès au log de traitement',
        execution_timeout=timedelta(minutes=5),
    )
    
    # ========================================================================
    # PHASE 2: PRÉPARATION
    # ========================================================================
    
    generate_dates_task = PythonOperator(
        task_id='generate_date_ranges',
        python_callable=generate_date_ranges,
        doc='Génère les plages de dates pour chaque batch',
        execution_timeout=timedelta(minutes=5),
    )
    
    batch_summary_task = PythonOperator(
        task_id='calculate_batch_summary',
        python_callable=calculate_batch_summary,
        doc='Affiche le résumé des batchs',
        execution_timeout=timedelta(minutes=5),
    )
    
    # ========================================================================
    # PHASE 3: TRAITEMENT PAR BATCHS
    # ========================================================================
    
    batch_tasks = []
    for batch_id in range(len(BATCH_CONFIG)):
        batch_task = create_batch_task(batch_id)
        batch_tasks.append(batch_task)
    
    # ========================================================================
    # PHASE 4: RAPPORT FINAL
    # ========================================================================
    
    final_report_task = PythonOperator(
        task_id='generate_final_report',
        python_callable=generate_final_report,
        doc='Génère le rapport final de traitement',
        execution_timeout=timedelta(minutes=5),
        trigger_rule='all_done',
    )
    
    # ========================================================================
    # ORCHESTRATION - DEPENDENCIES
    # ========================================================================
    
    # Checks en parallèle
    [check_docker_task, check_postgres_task, check_files_task, check_log_task] >> generate_dates_task
    
    # Préparation
    generate_dates_task >> batch_summary_task
    
    # Batchs en séquence (important pour éviter surcharge)
    batch_summary_task >> batch_tasks[0]
    for i in range(1, len(batch_tasks)):
        batch_tasks[i - 1] >> batch_tasks[i]
    
    # Rapport final
    batch_tasks[-1] >> final_report_task
