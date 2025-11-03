# Data Warehouse Data Vault 2.0

Pipeline ETL automatisé pour charger 1826 fichiers CSV (2009-2013) dans une architecture Data Vault 2.0.

**Stack** : Python 3.11 • Airflow 2.8.1 • PostgreSQL 15 • Docker

---

## Démarrage Rapide
```bash
# Cloner et préparer
git clone https://github.com/VOTRE_USERNAME/data_warehouse_bout_en_bout.git
cd data_warehouse_bout_en_bout
mkdir -p daily_data processed_files

# Placer vos CSV dans daily_data/ (format: invoice-YYYY-MM-DD.csv)

# Démarrer Docker
docker-compose up -d

# Vérifier
docker-compose ps
```

**PostgreSQL** : `localhost:5432` (user: sylla, password: sylla, db: mydatabase)

---

## Structure
```
├── docker-compose.yml       # Services Docker
├── Dockerfile               # Image ETL
├── requirements.txt         # Dépendances Python
├── sql/                     # Scripts SQL (init + schema)
├── etl/ETL.py              # Pipeline ETL principal
├── airflow/dags/           # DAG Airflow
├── daily_data/             # CSV sources (gitignored)
└── processed_files/        # Logs (gitignored)
```

---

## Utilisation

### Avec Airflow
```bash
# Installer Airflow
python3 -m venv airflow_env
source airflow_env/bin/activate
pip install -r requirements.txt

# Configurer
export AIRFLOW_HOME=$(pwd)/airflow
airflow db init
airflow users create --username admin --password admin --role Admin \
  --firstname Admin --lastname User --email admin@example.com

# Démarrer
airflow webserver -p 8080 &
airflow scheduler &
```

Interface : http://localhost:8080 → Activer DAG `etl_datavault_historical_load_v6`

### Sans Airflow (test)
```bash
source airflow_env/bin/activate
python etl/ETL.py 20090101
```

---

## Configuration

**Changer credentials** : Modifier `docker-compose.yml` (lignes 15-17) ET `etl/ETL.py` (lignes 50-56)

**Changer chemins** : Modifier `airflow/dags/...py` (ligne 30)

---

## Data Vault

- **7 Hubs** : Customer, Employee, Invoice, InvoiceLine, Track, Location, Title
- **8 Links** : Relations entre entités
- **9 Satellites** : Attributs historisés (SCD Type 2)

**Total** : 24 tables avec hash keys MD5 et change data capture

---

## Monitoring
```bash
# Progression
wc -l processed_files/processed_files.txt

# Statistiques DB
docker exec datawarehouse psql -U sylla -d mydatabase -c \
  "SELECT COUNT(*) FROM hub_customer;"

# Logs
docker logs -f etl_python
tail -f processed_files/etl_errors.log
```

---

## Problèmes Courants

**Port 5432 occupé** : Arrêter PostgreSQL local ou changer port dans docker-compose.yml

**Docker non accessible** : Démarrer Docker Desktop

**Permission denied** : `chmod -R 755 processed_files/`

**CSV non trouvés** : Vérifier format `invoice-YYYY-MM-DD.csv` dans `daily_data/`

---

## Technologies

Python 3.11+ • Airflow 2.8.1 • PostgreSQL 15 • Docker Compose 3.9 • Pandas 2.1.1 • Psycopg2 2.9.9

---

## Licence

MIT

---

**Auteur** : Sylla Oumarou (oumarousylla11@gmail.com)

> Projet éducatif - Credentials (sylla/sylla) volontairement simples
