# Databricks notebook source
# Run once to create the schemas and managed input volume.
from runtime import config
catalog,batch,input_folder=config(spark,dbutils)
print("Upload data/day1, data/day2 and data/day3 files under:")
print(f"/Volumes/{catalog}/car_company_bronze/inputs/")
