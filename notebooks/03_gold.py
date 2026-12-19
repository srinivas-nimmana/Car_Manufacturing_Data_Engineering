# Databricks notebook source
# Member 3. For this small teaching dataset, build the desired current snapshot
# from Silver and MERGE it into the seven Gold tables (not append).
from logic import make_gold, GOLD
from runtime import config, state, merge
catalog,batch,folder=config(spark,dbutils)
current=state(spark,catalog)
assert current["vehicle"], "Run Silver first"
gold=make_gold(current)
for table,(keys,schema) in GOLD.items():
    merge(spark,f"{catalog}.car_company_gold.{table}",gold[table],schema,keys,snapshot=True)
print({table:len(rows) for table,rows in gold.items()})
