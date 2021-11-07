## Pregunta 1
## Diagrama y descripción del proceso del modelo multidimensional propuesto.


Hola en este modelo entidad relación podemos observar una tabla de hechos la cual nos centralizara cada una de las transacciones generadas en nuestro sistema de vuelos, tiene una serie de dimensiones que soportan las preguntas de negocio cuando necesitemos analizar la información por clase, aeropuerto, fechas, anos semestres etc, aunque es una versión inicial se tendría el poder de responder muchas preguntas del negocio.

Diagrama de Visio: https://github.com/cftorresg/datos/blob/main/DIER.vsdx

![Diagrama Entidad Relacion](https://github.com/cftorresg/datos/blob/main/ER.PNG)


## Pregunta 2
## Diagrama y descripción del proceso de ETL propuesto.

En el proceso de carga podemos observar las siguientes actividades

1.se mueven las fuentes de datos a un stage.
2.Pyspark, Python nos permite PRIMERO Extraer la información, limpiar y cargas las DIMENSIONES, para generar todas las srks que luego vamos a colocar relacionadas en la tabla de hechos
3.SEGUNDO se carga la tabla de hechos con todas las SRKS de las tablas de dimensiones por lo tanto las ETLS deben tener la lógica necesaria para hacer esta carga correctamente y tener nuestra tabla de hechos con todas las transacciones posibles y completas posibles.
4.En el modelo multidimensional podremos hacer unas pruebas antes de generar tableros de control o cubos intentando responder las preguntas de negocio con la información que tenemos en el modelo, multidimensional.

![](https://github.com/cftorresg/datos/blob/main/procesodecarga.PNG)


CODIGO EJERCICIO 2

!apt-get install openjdk-8-jdk-headless -qq > /dev/null
!wget -q https://downloads.apache.org/spark/spark-3.2.0/spark-3.2.0-bin-hadoop2.7.tgz
!tar xf spark-3.2.0-bin-hadoop2.7.tgz

import os
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ["SPARK_HOME"] = "/content/spark-3.2.0-bin-hadoop2.7"

!pip install -q findspark
!pip install -q pyspark
!pip install -q spark-df-profiling

import findspark
findspark.init()

from pyspark.sql import SparkSession

spark = SparkSession.builder\
        .master("local")\
        .appName("Colab")\
        .config('spark.ui.port', '4050')\
        .getOrCreate()

aeropuertos = 'aeropuertos.csv'
vuelos = 'vuelos.csv'
from pyspark import SparkFiles
spark.sparkContext.addFile(f'https://raw.githubusercontent.com/MIAD-Modelo-Datos/Recursos/main/Infraestructura%20visible/Etapa%201/{aeropuertos}')
spark.sparkContext.addFile(f'https://raw.githubusercontent.com/MIAD-Modelo-Datos/Recursos/main/Infraestructura%20visible/Etapa%201/{vuelos}')

df_aeropuertos = spark.read.csv('file://'+SparkFiles.get(aeropuertos), header=True, inferSchema=True)
df_vuelos = spark.read.csv('file://'+SparkFiles.get(vuelos), header=True, inferSchema=True)

df_aeropuertos.createOrReplaceTempView("aeropuertos")
df_vuelos.createOrReplaceTempView("vuelos")

spark.sql('''
    select 
    sigla, iata, nombre, municipio, departamento, 
    categoria, cast(latitud as string) latitud, cast(longitud as string) longitud, 
    propietario, explotador, longitud_pista, ancho_pista, cast(pbmo as double) pbmo, 
    elevacion, resolucion, cast(fecha_construccion as date) fecha_construccion,
    cast(fecha_vigencia as date) fecha_vigencia, clase, tipo, cast(numero_vuelos_origen as int) numero_vuelos_origen,
    cast(gcd_departamento as string) gcd_departamento, cast(gcd_municipio as string) gcd_municipio
    from aeropuertos
''').createOrReplaceTempView("_aeropuertos")


spark.sql('''
  select cast(ano as string) ano, cast(mes as string) mes, origen, destino, tipo_equipo, tipo_vuelo, trafico, empresa, 
  cast(vuelos as double) vuelos, cast(sillas as double) sillas, carga_ofrecida, cast(pasajeros as double) pasajeros, carga_bordo,
  cast(UNIX_TIMESTAMP(concat(case length(mes) when 1 then '0' else '' end, cast(mes as string),'/','01','/',cast(ano as string)), 'MM/dd/yyyy') as timestamp) fecha
  from vuelos where mes>=0 and ano >=0
''').createOrReplaceTempView('_vuelos')

#Creacion de tablas dimension tiempo
tabla = "DIM_TIEMPO"
query = "SELECT ROW_NUMBER() OVER (ORDER BY FECHA) SRK_FECHA, * FROM (SELECT DISTINCT fecha FECHA, YEAR(fecha) ANHO, ceil(month(fecha)/6) SEMESTRE,  ceil(month(fecha)/3) TRIMESTRE, MONTH(fecha) MES, DAY(fecha) DIA from _vuelos)"
c_tabla = "CREATE TABLE {} USING CSV AS {}".format(tabla, query)
spark.sql(c_tabla)

spark.sql("select * from DIM_TIEMPO").show(10)

#Creacion de tablas dimension clase
tabla = "DIM_CLASE"
query_base = 'select DISTINCT tipo_equipo TIPO_EQUIPO, tipo_vuelo TIPO_VUELO, trafico TRAFICO, empresa EMPRESA from _vuelos'
query = "SELECT ROW_NUMBER() OVER (ORDER BY TIPO_EQUIPO, TIPO_VUELO, TRAFICO, EMPRESA) SRK_CLASE, * FROM ({})".format(query_base)
c_tabla = "CREATE TABLE {} USING CSV AS {}".format(tabla, query)
spark.sql(c_tabla)

spark.sql("select * from DIM_CLASE").show(10)

#Creacion de tablas dimension aeropuertos
tabla = "DIM_AEROPUERTO"
query_base = '''select DISTINCT iata IATA, sigla SIGLA, nombre NOMBRE
, municipio MUNICIPIO, 
departamento DEPARTAMENTO, categoria CATEGORIA, latitud LATITUD,
longitud LONGITUD,
propietario PROPIETARIO, explotador EXPLOTADOR, 
longitud_pista LONGITUD_PISTA, ancho_pista ANCHO_PISTA, 
pbmo PBMO, elevacion ELEVACION, clase CLASE, tipo TIPO 
from _aeropuertos'''
query = "SELECT ROW_NUMBER() OVER (ORDER BY IATA, SIGLA) SRK_AEROPUERTO, * FROM ({})".format(query_base)
c_tabla = "CREATE TABLE {} USING CSV AS {}".format(tabla, query)
spark.sql(c_tabla)

spark.sql("select * from DIM_AEROPUERTO").show(10)

#Creacion de tablas
#Tabla de hechos de vuelos
tabla = "FACT_VUELO"
query_base = '''
SELECT 'SALIENTE' TIPO, 
A.SRK_AEROPUERTO, 
F.SRK_FECHA,
C.SRK_CLASE,
vuelos VUELOS,
sillas SILLAS,
carga_ofrecida CARGA_OFRECIDA,
pasajeros PASAJEROS,
carga_bordo CARGA_BORDO
FROM vuelos_ok V INNER JOIN DIM_AEROPUERTO A on V.origen = a.SIGLA
INNER JOIN DIM_TIEMPO F ON V.fecha = F.FECHA
INNER JOIN DIM_CLASE C ON V.tipo_equipo = C.TIPO_EQUIPO AND V.tipo_vuelo = C.TIPO_VUELO AND V.trafico = C.TRAFICO AND V.empresa = C.EMPRESA
UNION
SELECT 'ENTRANTE' TIPO, 
A.SRK_AEROPUERTO, 
F.SRK_FECHA,
C.SRK_CLASE,
vuelos VUELOS,
sillas SILLAS,
carga_ofrecida CARGA_OFRECIDA,
pasajeros PASAJEROS,
carga_bordo CARGA_BORDO
FROM vuelos_ok V INNER JOIN DIM_AEROPUERTO A on V.destino = a.SIGLA
INNER JOIN DIM_TIEMPO F ON V.fecha = F.FECHA
INNER JOIN DIM_CLASE C ON V.tipo_equipo = C.TIPO_EQUIPO AND V.tipo_vuelo = C.TIPO_VUELO AND V.trafico = C.TRAFICO AND V.empresa = C.EMPRESA
'''
query = "SELECT ROW_NUMBER() OVER (ORDER BY TIPO, SRK_AEROPUERTO, SRK_FECHA, SRK_CLASE) SRK_FACT_VUELO, * FROM ({})".format(query_base)
c_tabla = "CREATE TABLE {} USING CSV AS {}".format(tabla, query)
spark.sql(c_tabla)

spark.sql('DESCRIBE TABLE DIM_TIEMPO').show()

spark.sql('DESCRIBE TABLE DIM_CLASE').show()

spark.sql('DESCRIBE TABLE DIM_AEROPUERTO').show()







## Pregunta 3
## Ejemplos de las filas que tienen las dimensiones y tablas de hecho creadas.

SCRIPT TABLAS


USE [Vuelos_Datawarehouse]
GO

/****** Object:  Table [dbo].[Fact_Vuelos]    Script Date: 11/7/2021 2:00:33 PM ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO

CREATE TABLE [dbo].[Fact_Vuelos](
	[Srk_Fact_Vuelos] [int] IDENTITY(1,1) NOT NULL,
	[Srk_Aeropuerto] [int] NULL,
	[Srk_Fecha] [int] NULL,
	[Srk_Clase] [int] NULL,
	[Num_Vuelo] [varchar](50) NULL,
	[Carga_Bordo] [float] NULL,
	[Pasajeros] [int] NULL,
	[Sillas] [int] NULL,
	[Vuelos] [int] NULL,
 CONSTRAINT [PK_Fact_Vuelos] PRIMARY KEY CLUSTERED 
(
	[Srk_Fact_Vuelos] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
) ON [PRIMARY]
GO


USE [Vuelos_Datawarehouse]
GO

/****** Object:  Table [dbo].[Dim_Fecha]    Script Date: 11/7/2021 2:00:28 PM ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO

CREATE TABLE [dbo].[Dim_Fecha](
	[Srk_Fecha] [int] NULL,
	[Fecha] [date] NULL,
	[Ano] [int] NULL,
	[Semestre] [varchar](50) NULL,
	[Trimestre] [int] NULL,
	[Mes] [int] NULL,
	[Dia] [int] NULL
) ON [PRIMARY]
GO


USE [Vuelos_Datawarehouse]
GO

/****** Object:  Table [dbo].[Dim_Clase]    Script Date: 11/7/2021 2:00:23 PM ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO

CREATE TABLE [dbo].[Dim_Clase](
	[Srk_Clase] [int] IDENTITY(1,1) NOT NULL,
	[Tipo_Equipo] [varchar](50) NULL,
	[Tipo_Vuelo] [varchar](50) NULL,
	[Trafico] [numeric](18, 0) NULL,
	[Empresa] [nvarchar](50) NULL,
 CONSTRAINT [PK_Dim_Clase] PRIMARY KEY CLUSTERED 
(
	[Srk_Clase] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
) ON [PRIMARY]
GO


USE [Vuelos_Datawarehouse]
GO

/****** Object:  Table [dbo].[Dim_Aeropuerto]    Script Date: 11/7/2021 2:00:16 PM ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO

CREATE TABLE [dbo].[Dim_Aeropuerto](
	[Srk_Aeropuerto] [int] IDENTITY(1,1) NOT NULL,
	[bk_Aeropuerto] [varchar](50) NULL,
	[IATA] [varchar](50) NULL,
	[Sigla] [varchar](50) NULL,
	[Nombre] [varchar](50) NULL,
	[Municipio] [varchar](50) NULL,
	[Departamento] [varchar](50) NULL,
	[Categoria] [varchar](50) NULL,
	[Latitud] [float] NULL,
	[Longitud] [float] NULL,
	[Propietario] [varchar](50) NULL,
	[Explotador] [varchar](50) NULL,
	[Longitud_Pista] [float] NULL,
	[Ancho_Pista] [float] NULL,
	[PBMO] [float] NULL,
	[Elevacion] [float] NULL,
	[Clase] [varchar](50) NULL,
	[Tipo] [varchar](50) NULL,
 CONSTRAINT [PK_Dim_Aeropuerto] PRIMARY KEY CLUSTERED 
(
	[Srk_Aeropuerto] ASC
)WITH (PAD_INDEX = OFF, STATISTICS_NORECOMPUTE = OFF, IGNORE_DUP_KEY = OFF, ALLOW_ROW_LOCKS = ON, ALLOW_PAGE_LOCKS = ON, OPTIMIZE_FOR_SEQUENTIAL_KEY = OFF) ON [PRIMARY]
) ON [PRIMARY]
GO

DIM FECHA DATOS:
+---------+-------------------+----+--------+---------+---+---+
|SRK_FECHA|              FECHA|ANHO|SEMESTRE|TRIMESTRE|MES|DIA|
+---------+-------------------+----+--------+---------+---+---+
|        1|2010-01-01 00:00:00|2010|       1|        1|  1|  1|
|        2|2010-02-01 00:00:00|2010|       1|        1|  2|  1|
|        3|2010-03-01 00:00:00|2010|       1|        1|  3|  1|
|        4|2010-04-01 00:00:00|2010|       1|        2|  4|  1|
|        5|2010-05-01 00:00:00|2010|       1|        2|  5|  1|
|        6|2010-06-01 00:00:00|2010|       1|        2|  6|  1|
|        7|2010-07-01 00:00:00|2010|       2|        3|  7|  1|
|        8|2010-08-01 00:00:00|2010|       2|        3|  8|  1|
|        9|2010-09-01 00:00:00|2010|       2|        3|  9|  1|
|       10|2010-10-01 00:00:00|2010|       2|        4| 10|  1|
+---------+-------------------+----+--------+---------+---+---+
only showing top 10 rows

DIM_CLASE DATOS:

+---------+-----------+----------+-------+-------+
|SRK_CLASE|TIPO_EQUIPO|TIPO_VUELO|TRAFICO|EMPRESA|
+---------+-----------+----------+-------+-------+
|        1|        318|         A|      N|AVIANCA|
|        2|        318|         C|      N|AVIANCA|
|        3|        318|         R|      N|AVIANCA|
|        4|        318|         R|    nan|AVIANCA|
|        5|        319|         A|      N|AVIANCA|
|        6|        319|         C|      N|AVIANCA|
|        7|        319|         R|      N|AVIANCA|
|        8|        319|         R|      N|    SAM|
|        9|        319|         R|    nan|AVIANCA|
|       10|        330|         A|      N|AVIANCA|
+---------+-----------+----------+-------+-------+
only showing top 10 rows

DIM_AEROPUERTOS DATA

+--------------+----+-----+--------------------+-----------+----------------+-------------+-------+--------+-------------+--------------------+--------------+-----------+-------+---------+-----+---------+
|SRK_AEROPUERTO|IATA|SIGLA|              NOMBRE|  MUNICIPIO|    DEPARTAMENTO|    CATEGORIA|LATITUD|LONGITUD|  PROPIETARIO|          EXPLOTADOR|LONGITUD_PISTA|ANCHO_PISTA|   PBMO|ELEVACION|CLASE|     TIPO|
+--------------+----+-----+--------------------+-----------+----------------+-------------+-------+--------+-------------+--------------------+--------------+-----------+-------+---------+-----+---------+
|             1| ACD|  ACD|   ALCIDES FERNANDEZ|     Acandí|           Chocó|     Regional| 8.4969|-77.2739|  INCORA LTDA|           MUNICIPIO|        1200.0|       16.0|    NaN|     50.0|   3A|  Público|
|             2| ACL|  ACL|           AGUACLARA|Sabanalarga|        Casanare|    Aeródromo| 4.7333|-73.0583|CORREGIMIENTO|       CORREGIMIENTO|         800.0|       25.0|12202.0|   1033.0|   1C|  Público|
|             3| ACR|  ACR|          ARARACUARA|     Solano|         Caquetá|     Regional|-0.6008|-72.3981|  GOBERNACION|         GOBERNACION|        1300.0|       30.0|27000.0|    800.0|   3C|  Público|
|             4| ADZ|  ADZ|GUSTAVO ROJAS PIN...| San Andrés|San Andrés islas|Internacional|12.5837|-81.7113|    AEROCIVIL|           AEROCIVIL|        2380.0|       36.0|    NaN|     18.0|   4D|Aerocivil|
|             5| AFI|  AFI|              EL RIO|     Amalfi|       Antioquia|    Aeródromo| 6.8954|-75.0475|    AEROCIVIL|           AEROCIVIL|         970.0|       20.0| 3500.0|   4831.0|   2A|Aerocivil|
|             6| APO|  APO|ANTONIO ROLDAN BE...|     Carepa|       Antioquia|     Nacional| 7.8118|-76.7164|    AEROCIVIL|EN CONCESION- SOA...|        2180.0|       30.0|    NaN|     46.0|   4C|Aerocivil|
|             7| ARO|  ARO|           ARBOLETES|  Arboletes|       Antioquia|    Aeródromo| 8.8394|  -76.43|    MUNICIPIO|           MUNICIPIO|        1100.0|       10.0| 6000.0|     13.0|   2B|  Público|
|             8| ARQ|  ARQ|          EL TRONCAL|  Arauquita|          Arauca|    Aeródromo| 7.0211|-71.3889|    AEROCIVIL|           AEROCIVIL|         960.0|       12.0|12202.0|    509.0|   2C|Aerocivil|
|             9| AUC|  AUC|SANTIAGO PEREZ QU...|     Arauca|          Arauca|     Nacional| 7.0689| -70.737|    AEROCIVIL|           AEROCIVIL|        2100.0|       30.0|    NaN|    418.0|   4C|Aerocivil|
|            10| AZT|  ZPS|GUILLERMO GOMEZ O...|   Zapatoca|       Santander|    Aeródromo| 6.7674|-73.2846|    MUNICIPIO|           MUNICIPIO|         700.0|       14.0| 2300.0|   5918.0|   1A|  Público|
+--------------+----+-----+--------------------+-----------+----------------+-------------+-------+--------+-------------+--------------------+--------------+-----------+-------+---------+-----+---------+
only showing top 10 rows


FACT TABLE

![](https://github.com/cftorresg/datos/blob/main/tabla.PNG)



## Pregunta 4
## Adaptación del tablero de control creado previamente para que tome los datos de la base de datos creada y poblada.


1. se conecta el tablero a la base de datos
2. se genera el modelo con sus relaciones en power bi

![](https://github.com/cftorresg/datos/blob/main/tablero1.PNG)


![](https://github.com/cftorresg/datos/blob/main/tablero2.PNG)


