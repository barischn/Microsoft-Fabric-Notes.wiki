LH'larda aynı anda update işlemi yapmak istediğimizde bir işleme izin vermektedir. Update edebilmek için birden fazla denemek gerekmektedir.



from py4j.protocol import Py4JJavaError
import time, random

table_name = spark.sql("SET -v").filter("key = 'myapp.TableName'").collect()  # sadece örnek, sen kendi değeri geçiyorsun
# Yukarıdaki satır sadece illüstrasyon; sen zaten '${myapp.TableName}' ve '${myapp.LastUpdateTime}' sağlıyorsun.

merge_sql = f"""
MERGE INTO LH_Gold.Watermark AS t
USING (SELECT
         '${{myapp.TableName}}' AS TableName,
         try_cast('${{myapp.LastUpdateTime}}' as TIMESTAMP) AS LastUpdateTime
      ) AS s
ON t.TableName = s.TableName
WHEN MATCHED THEN UPDATE SET t.LastUpdateTime = s.LastUpdateTime
WHEN NOT MATCHED THEN INSERT (TableName, LastUpdateTime) VALUES (s.TableName, s.LastUpdateTime)
"""

max_retries = 6
base_sleep = 0.5  # saniye

for attempt in range(1, max_retries+1):
    try:
        spark.sql(merge_sql)
        break  # başarılı
    except Py4JJavaError as e:
        msg = str(e.java_exception) if hasattr(e, "java_exception") else str(e)
        # Delta eşzamanlılık hataları tipik olarak bu anahtar kelimeleri içerir:
        if "DELTA_CONCURRENT_APPEND" in msg or "Concurrent" in msg:
            if attempt == max_retries:
                raise
            # jitter'lı exponential backoff
            sleep_s = base_sleep * (2 ** (attempt-1)) * (1 + random.random()*0.25)
            time.sleep(sleep_s)
        else:
            # farklı bir hata ise tekrar denemenin anlamı yok
            raise