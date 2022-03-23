# Austrialian Unity EDP Spark Core Code Setup

This repository contains all the code componenents required to run the spark code for the Enterprise Data Platform

Components available
- Data ingestion
- Rules Engine

## Getting Started

The instructions below will help deploy the code components in the below repository.

### Prerequisites

No dependencies with any other repository 

### Aws code deployments

Step 1: Build [Powershell]
```
.\build.ps1
```

Step 2: Deploy [Powershell]

```
.\deploy.ps1 -env [dev|tst|int|stg|prd] 
```

All template parameters can be overriden by specifying the correct ParamterKey and Value combination

### Authors

* **Emerson Antony** 
* **Salfin Matthew**
* **Jerry James**

### Project

PROJECT GUARDIAN

### Following python modules are required in EMR to run the ingestion framework and Rules Engine.
###### The list is the result from the command $ pip-3.6 freeze    or  sudo python3.6 -m pip freeze

```
aiobotocore==1.1.2
aiohttp==3.6.3
aioitertools==0.7.0
async-timeout==3.0.1
attrs==20.2.0
beautifulsoup4==4.8.1
boto==2.49.0
boto3==1.14.63
botocore==1.17.44
chardet==3.0.4
docutils==0.15.2
fsspec==0.8.4
idna==2.10
idna-ssl==1.1.0
jmespath==0.10.0
lxml==4.4.2
multidict==4.7.6
mysqlclient==1.4.6
nltk==3.4.5
nose==1.3.4
numpy==1.19.2
pandas==1.0.5
pg8000==1.15.2
py-dateutil==2.2
pyarrow==1.0.1
python-dateutil==2.8.1
python36-sagemaker-pyspark==1.2.6
pytz==2020.1
PyYAML==3.11
s3fs==0.5.1
s3transfer==0.3.3
scramp==1.1.1
six==1.15.0
soupsieve==1.9.5
SQLAlchemy==1.3.19
typing-extensions==3.7.4.3
urllib3==1.25.11
windmill==1.6
wrapt==1.12.1
yarl==1.5.1
```
