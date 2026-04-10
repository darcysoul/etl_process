from datetime import datetime, timedelta
import os
import pandas as pd
from airflow import DAG
from airflow.utils.email import send_email
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException


RAW_DIR = "/opt/airflow/data/raw"
PROCESSED_DIR = "/opt/airflow/data/processed"


def get_raw_filename(ds):
    return f"transactions_{ds}.csv"


def get_processed_filename(ds):
    return f"transactions_{ds}_processed.csv"


def extract(ds, **context):
    """Проверяем наличие файла за дату. Если нет — пропускаем весь пайплайн."""
    raw_file = os.path.join(RAW_DIR, get_raw_filename(ds))

    if not os.path.exists(raw_file):
        error = f"Файл за дату {ds} не найден: {raw_file} — пропускаем DAG"
        print(error)
        send_quality_alert(ds, errors=[error], quality="not_found", **context)
        raise AirflowSkipException()
    print(f"Найден файл: {raw_file}")
    
    return raw_file


def check_already_processed(ds, **context):
    """
    Проверяем, не был ли уже обработан файл за эту дату.
    Если да — пропускаем трансформацию и последующие задачи.
    """
    processed_path = os.path.join(PROCESSED_DIR, get_processed_filename(ds))

    if os.path.exists(processed_path):
        error = f"Файл за дату {ds} уже обработан: {processed_path} — пропускаем"
        print(error)
        send_quality_alert(ds, errors=[error], quality="already_processed", **context)
        raise AirflowSkipException()


def send_quality_alert(ds, errors=None, quality=None, **context):
    from airflow.utils.email import send_email

    subject = f"Airflow alert: ошибки за {ds}"
    error_list = "<br>".join(errors) if errors else "Нет описания"

    if quality == "not_found":
        failure_reason = "Файл не найден"
    elif quality == "already_processed":
        failure_reason = "Файл уже обработан"
    elif quality == "quality_failed":
        failure_reason = "Ошибки качества данных"
    else:
        failure_reason = "Ошибка"

    body = f"""
    <h3>{failure_reason}</h3>
    <p>Дата: {ds}</p>
    <p>Ошибки:</p>
    <p>{error_list}</p>
    """

    send_email(
        to="Katzcult@yandex.ru",
        subject=subject,
        html_content=body
    )


def quality_check(ds, **context):
    """Проверки качества данных: не пустая таблица, нет NULL в transaction_id, нет отрицательных amount, transaction_id уникален."""
    raw_path = os.path.join(RAW_DIR, get_raw_filename(ds))
    df = pd.read_csv(raw_path)

    errors = []

    # Не пустая таблица
    if len(df) == 0:
        raise ValueError(f"Quality check failed: таблица пустая за дату {ds}")

    # Нет NULL в transaction_id
    if df['transaction_id'].isnull().any():
        errors.append(f"Quality check: найдены NULL transaction_id за {ds}")

    # Нет отрицательных amount
    if (df['amount'] < 0).any():
        errors.append(f"Quality check: отрицательные amount за {ds}")

    # transaction_id уникален
    if df['transaction_id'].duplicated().any():
        errors.append(f"Quality check: дубликаты transaction_id за {ds}")

    if errors:
        print(f"Найдены ошибки: {errors}")
        send_quality_alert(ds, errors=errors, quality="quality_failed", **context)
    else:
        print(f"Quality OK ({len(df)} строк)")


def transform(ds, **context):
    """
    Трансформация данных: удаляем строки с NULL id, 
    отрицательными amount, дубликаты. Добавляем колонку load_date.
    """
    raw_path = os.path.join(RAW_DIR, get_raw_filename(ds))
    df = pd.read_csv(raw_path)

    initial_rows = len(df)

    # Удаляем NULL id
    df = df.dropna(subset=['transaction_id'])

    # Удаляем отрицательные amount
    df = df[df['amount'] >= 0]

    # Удаляем дубликаты
    df = df.drop_duplicates(subset=['transaction_id'])

    if initial_rows != len(df):
        print(f"Удалено строк: {initial_rows - len(df)}")

    df['event_time'] = pd.to_datetime(df['event_time'])
    df['load_date'] = ds

    temp_path = os.path.join(PROCESSED_DIR, f"temp_{ds}.csv")
    df.to_csv(temp_path, index=False)

    return temp_path


def load(ds, **context):
    """Загрузка данных: сохраняем файл в папку processed."""
    ti = context['ti']
    temp_path = ti.xcom_pull(task_ids='transform_and_clean')

    df = pd.read_csv(temp_path)

    if len(df) == 0:
        raise ValueError(f"После очистки пусто за {ds}")

    processed_path = os.path.join(PROCESSED_DIR, get_processed_filename(ds))
    df.to_csv(processed_path, index=False)

    os.remove(temp_path)

    print(f"Сохранено: {processed_path} ({len(df)} строк)")


def cleanup_old_raw_data(ds, **context):
    """Удаляем сырые файлы старше 14 дней"""
    cutoff_date = datetime.strptime(ds, "%Y-%m-%d") - timedelta(days=14)
    
    for filename in os.listdir(RAW_DIR):
        if not filename.startswith("transactions_"):
            continue
        try:
            date_str = filename.replace("transactions_", "").replace(".csv", "")
            file_date = datetime.strptime(date_str, "%Y-%m-%d")
            
            if file_date < cutoff_date:
                filepath = os.path.join(RAW_DIR, filename)
                os.remove(filepath)
                print(f"Удалён устаревший raw файл: {filename}")
        except Exception as e:
            print(f"Не удалось обработать файл {filename}: {e}")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": True,
    "email_on_retry": False,
    "email_conn_id": "smtp_default",
    "email": "Katzcult@yandex.ru",
}


with DAG(
    dag_id="00_etl_transactions_daily",
    default_args=default_args,
    description="Инкрементальный ETL с проверками качества и очисткой raw",
    schedule="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=8,
    tags=["etl"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    t_check_if_processed = PythonOperator(
        task_id="check_already_processed",
        python_callable=check_already_processed,
    )

    t_quality_check = PythonOperator(
        task_id="quality_check",
        python_callable=quality_check,
    )

    t_transform = PythonOperator(
        task_id="transform_and_clean",
        python_callable=transform,
    )

    t_load = PythonOperator(
        task_id="load",
        python_callable=load,
        trigger_rule="all_success",
    )

    t_cleanup = PythonOperator(
        task_id="cleanup_old_raw",
        python_callable=cleanup_old_raw_data,
        trigger_rule="all_done",
    )

    t_extract >> t_check_if_processed >> t_quality_check >> t_transform >> t_load >> t_cleanup


if __name__ == "__main__":
    dag.test()
