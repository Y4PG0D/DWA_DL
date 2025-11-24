import json
import os
import psycopg2
import pandas as pd
import requests
import numpy as np


ENDPOINT = os.environ['ENDPOINT']
DB_NAME = os.environ['DB_NAME']
USERNAME = os.environ['USERNAME']
PASSWORD = os.environ['PASSWORD']


def lambda_handler(event, context):

    try:
        print("host={} dbname={} user={} password={}".format(ENDPOINT, DB_NAME, USERNAME, PASSWORD))
        conn = psycopg2.connect("host={} dbname={} user={} password={}".format(ENDPOINT, DB_NAME, USERNAME, PASSWORD))

    except psycopg2.Error as e:
        print("Error: Could not make connection to the Postgres database")
        print(e)

    try:
        cur = conn.cursor()
    except psycopg2.Error as e:
        print("Error: Could not get curser to the Database")
        print(e)

    # Auto commit is very important
    conn.set_session(autocommit=True)

    cur.execute("CREATE TABLE IF NOT EXISTS test (col1 int, col2 int, col3 int);")

    try:
        cur.execute("INSERT INTO test (col1, col2, col3) \
                 VALUES (%s, %s, %s)", \
                 (55555, 55555, 5555))
    except psycopg2.Error as e:
        print("Error: Inserting Rows")
        print (e)


    try:
        cur.execute("SELECT * FROM test;")
    except psycopg2.Error as e:
        print("Error: select *")
        print (e)

    row = cur.fetchone()
    while row:
        print(row)
        row = cur.fetchone()

    cur.close()
    conn.close()



    
