
Untitled0.ipynb
Untitled0.ipynb_
[1]
33 s
!apt-get install openjdk-8-jdk-headless -qq > /dev/null
!wget -q https://downloads.apache.org/spark/spark-3.2.0/spark-3.2.0-bin-hadoop2.7.tgz
!tar xf spark-3.2.0-bin-hadoop2.7.tgz
[2]
0 s
import os
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ["SPARK_HOME"] = "/content/spark-3.2.0-bin-hadoop2.7"
[3]
53 s
!pip install -q findspark
!pip install -q pyspark
!pip install -q spark-df-profiling
     |████████████████████████████████| 281.3 MB 43 kB/s 
     |████████████████████████████████| 198 kB 70.9 MB/s 
  Building wheel for pyspark (setup.py) ... done
     |████████████████████████████████| 91 kB 5.8 MB/s 
[4]
0 s
import findspark
findspark.init()
[5]
6 s
from pyspark.sql import SparkSession

spark = SparkSession.builder\
        .master("local")\
        .appName("Colab")\
        .config('spark.ui.port', '4050')\
        .getOrCreate()
[6]
from pyspark import SparkFiles
spark.sparkContext.addFile(f'https://raw.githubusercontent.com/MIAD-Modelo-Datos/Recursos/main/Infraestructura%20visible/Etapa%201/aeropuertos.csv')
spark.sparkContext.addFile(f'https://raw.githubusercontent.com/MIAD-Modelo-Datos/Recursos/main/Infraestructura%20visible/Etapa%201/vuelos.csv')
spark.sparkContext
[7]
9 s
df_aeropuertos = spark.read.csv('file://'+SparkFiles.get('aeropuertos.csv'), header=True, inferSchema=True)
df_vuelos = spark.read.csv('file://'+SparkFiles.get('vuelos.csv'), header=True, inferSchema=True)

df_aeropuertos.createOrReplaceTempView("aeropuertos")
df_vuelos.createOrReplaceTempView("vuelos")
[8]
0 s
df_aeropuertos.printSchema()
root
 |-- _c0: integer (nullable = true)
 |-- sigla: string (nullable = true)
 |-- iata: string (nullable = true)
 |-- nombre: string (nullable = true)
 |-- municipio: string (nullable = true)
 |-- departamento: string (nullable = true)
 |-- categoria: string (nullable = true)
 |-- latitud: double (nullable = true)
 |-- longitud: double (nullable = true)
 |-- propietario: string (nullable = true)
 |-- explotador: string (nullable = true)
 |-- longitud_pista: double (nullable = true)
 |-- ancho_pista: double (nullable = true)
 |-- pbmo: string (nullable = true)
 |-- elevacion: double (nullable = true)
 |-- resolucion: string (nullable = true)
 |-- fecha_construccion: string (nullable = true)
 |-- fecha_vigencia: string (nullable = true)
 |-- clase: string (nullable = true)
 |-- tipo: string (nullable = true)
 |-- numero_vuelos_origen: string (nullable = true)
 |-- gcd_departamento: integer (nullable = true)
 |-- gcd_municipio: integer (nullable = true)

[9]
0 s
df_vuelos.printSchema()
root
 |-- ano: integer (nullable = true)
 |-- mes: integer (nullable = true)
 |-- origen: string (nullable = true)
 |-- destino: string (nullable = true)
 |-- tipo_equipo: string (nullable = true)
 |-- tipo_vuelo: string (nullable = true)
 |-- trafico: string (nullable = true)
 |-- empresa: string (nullable = true)
 |-- vuelos: string (nullable = true)
 |-- sillas: string (nullable = true)
 |-- carga_ofrecida: double (nullable = true)
 |-- pasajeros: string (nullable = true)
 |-- carga_bordo: double (nullable = true)

[25]
1 s
spark.sql('select * from aeropuertos').summary('count', 'mean', 'stddev', 'min','max').show(1000)
+-------+------------------+-----+----+---------+---------+------------+---------+------------------+------------------+-----------+----------+-----------------+------------------+------+------------------+----------+------------------+--------------+-----+---------+--------------------+-----------------+------------------+
|summary|               _c0|sigla|iata|   nombre|municipio|departamento|categoria|           latitud|          longitud|propietario|explotador|   longitud_pista|       ancho_pista|  pbmo|         elevacion|resolucion|fecha_construccion|fecha_vigencia|clase|     tipo|numero_vuelos_origen| gcd_departamento|     gcd_municipio|
+-------+------------------+-----+----+---------+---------+------------+---------+------------------+------------------+-----------+----------+-----------------+------------------+------+------------------+----------+------------------+--------------+-----+---------+--------------------+-----------------+------------------+
|  count|               292|  292| 292|      292|      292|         292|      292|               292|               292|        292|       292|              292|               292|   292|               292|       292|               292|           292|  292|      292|                 292|              292|               292|
|   mean|274.26027397260276| null| NaN|     null|     null|        null|     null| 5.543335616438355|-73.24611404109585|        NaN|      null| 962.445205479452|17.633561643835616|   NaN|1073.3082191780823|       NaN|              null|           NaN|  4.0|     null|                 NaN|63.03767123287671| 63341.63698630137|
| stddev|248.70325006946265| null| NaN|     null|     null|        null|     null|2.3826685454671885|2.2960739088619917|        NaN|      null|540.0191104015921|10.356164406912008|   NaN|1580.8586233906904|       NaN|              null|           NaN|  0.0|     null|                 NaN|27.46134963485643|27463.258042601276|
|    min|                 2|  7FU| ACD| ACAPULCO|  Acacías|   Antioquia|Aeródromo|           -0.7831|          -81.7113|  AEROCIVIL| AEROCIVIL|            200.0|              10.0|1000.0|               0.0|     2,279|        1957-01-30|    2012-02-12|   0B|Aerocivil|                 1.0|                5|              5031|
|    max|               862|  ZPS| nan|YARIGUIES| Zapatoca|     Vichada| Regional|           13.3572|          -67.0776|        nan|TAES LTDA.|           3800.0|              75.0|   nan|            9740.0|       nan|        2018-12-30|           nan|   UL|  Público|                 nan|               99|             99773|
+-------+------------------+-----+----+---------+---------+------------+---------+------------------+------------------+-----------+----------+-----------------+------------------+------+------------------+----------+------------------+--------------+-----+---------+--------------------+-----------------+------------------+

[16]
5 s
spark.sql('select * from vuelos').summary('count', 'mean', 'stddev', 'min','max').show()
+-------+------------------+-----------------+------+-------+------------------+----------+-------+--------------------+------+------+------------------+---------+------------------+
|summary|               ano|              mes|origen|destino|       tipo_equipo|tipo_vuelo|trafico|             empresa|vuelos|sillas|    carga_ofrecida|pasajeros|       carga_bordo|
+-------+------------------+-----------------+------+-------+------------------+----------+-------+--------------------+------+------+------------------+---------+------------------+
|  count|             67599|            67599| 67599|  67599|             67599|     67599|  67599|               67599| 67599| 67599|             67599|    67599|             67599|
|   mean|2011.5928637997604|6.674359088152191|  null|   null| 425.0409356725146|      null|    NaN|                null|   NaN|   NaN| 46758.48664891492|      NaN| 5325.677899968939|
| stddev|1.1162151375421105|3.442955191548653|  null|   null|182.93161951904202|      null|    NaN|                null|   NaN|   NaN|230667.33670267835|      NaN|23415.901919555745|
|    min|              2010|                1|   7FU|    7FU|               318|         A|      N| AER CARIBE LIMITADA|     1|     0|               0.0|        0|               0.0|
|    max|              2013|               12|   ZPS|    VVC|              SR22|         T|    nan|VIAS AEREAS NACIO...|   nan|   nan|         7361385.0|      nan|         1062015.0|
+-------+------------------+-----------------+------+-------+------------------+----------+-------+--------------------+------+------+------------------+---------+------------------+

[32]
0 s
##Visualizar el número de pasajeros transportados en un rango de fechas de aeropuertos Internacionales a Colombia


spark.sql('select sum(pasajeros), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Internacional"  and  vul.pasajeros <> "nan" group by vul.ano,  vul.mes order by ano asc, mes asc ').show(100)
+--------------+----+---+
|sum(pasajeros)| ano|mes|
+--------------+----+---+
|     1528680.0|2010|  1|
|     1358855.0|2010|  2|
|     1606042.0|2010|  3|
|     1431730.0|2010|  4|
|     1769557.0|2010|  5|
|     1759208.0|2010|  6|
|     1842447.0|2010|  7|
|     1802082.0|2010|  8|
|     1558994.0|2010|  9|
|     2067788.0|2010| 10|
|     1731022.0|2010| 11|
|     2023021.0|2010| 12|
|     1699064.0|2011|  1|
|     1575778.0|2011|  2|
|     1780027.0|2011|  3|
|     1822448.0|2011|  4|
|     1792836.0|2011|  5|
|     1645338.0|2011|  6|
|     1870285.0|2011|  7|
|     1630946.0|2011|  8|
|     1593371.0|2011|  9|
|     1735601.0|2011| 10|
|     1740554.0|2011| 11|
|     2140623.0|2011| 12|
|     2157723.0|2012|  1|
|     1857418.0|2012|  2|
|     1685365.0|2012|  3|
|     1702058.0|2012|  4|
|     1679423.0|2012|  5|
|     2009599.0|2012|  6|
|     2265452.0|2012|  7|
|     1906273.0|2012|  8|
|     2037994.0|2012|  9|
|     2107605.0|2012| 10|
|     1966222.0|2012| 11|
|     2358191.0|2012| 12|
|     2106378.0|2013|  1|
|     1648071.0|2013|  2|
|     1673697.0|2013|  3|
|     2304866.0|2013|  4|
|     2667539.0|2013|  5|
|     2063444.0|2013|  6|
|     2151400.0|2013|  7|
|     1916272.0|2013|  8|
|     1904437.0|2013|  9|
|     2303307.0|2013| 10|
|     2010993.0|2013| 11|
|     1981243.0|2013| 12|
+--------------+----+---+

[33]
1 s
#Visualizar la carga transportada en un rango de fechas de aeropuertos Internacionales a Colombia

spark.sql('select sum(carga_bordo), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Internacional"  and  vul.carga_bordo <> "nan" group by vul.ano,  vul.mes order by ano asc, mes asc ').show(100)

+--------------------+----+---+
|    sum(carga_bordo)| ano|mes|
+--------------------+----+---+
|          7243006.36|2010|  1|
|   9485521.440000001|2010|  2|
|1.1250025349999998E7|2010|  3|
|          9635539.86|2010|  4|
|       1.015159595E7|2010|  5|
|          8207780.37|2010|  6|
|          8999624.47|2010|  7|
|   8957598.369999997|2010|  8|
|   9643087.719999999|2010|  9|
|1.2791583549999997E7|2010| 10|
|1.1385225379999999E7|2010| 11|
|       1.630879511E7|2010| 12|
|   9874780.370000001|2011|  1|
|   9875415.400000002|2011|  2|
|       1.182245596E7|2011|  3|
|1.0951700950000001E7|2011|  4|
|1.3789071799999999E7|2011|  5|
|       1.074657672E7|2011|  6|
|1.3895726100000001E7|2011|  7|
|1.0425632450000001E7|2011|  8|
|          8292661.25|2011|  9|
|1.1861896659999998E7|2011| 10|
|   9872922.680000002|2011| 11|
|       1.543668664E7|2011| 12|
|1.0060269940000001E7|2012|  1|
|          8615427.89|2012|  2|
|       1.041381019E7|2012|  3|
|1.0231764119999997E7|2012|  4|
|1.0446304249999998E7|2012|  5|
|   9739013.450000001|2012|  6|
|1.0976005889999997E7|2012|  7|
|   8871730.169999998|2012|  8|
|       1.240513887E7|2012|  9|
|1.0652734819999995E7|2012| 10|
|       1.095442841E7|2012| 11|
|1.3609474729999997E7|2012| 12|
|1.0906297740000004E7|2013|  1|
|   7831548.309999999|2013|  2|
|   9959110.610000001|2013|  3|
|       1.163454627E7|2013|  4|
|       1.287133875E7|2013|  5|
|       1.193353148E7|2013|  6|
|       1.734289851E7|2013|  7|
|1.3945470420000002E7|2013|  8|
|1.5701067399999999E7|2013|  9|
|1.5676513499999998E7|2013| 10|
|1.4305271479999997E7|2013| 11|
|       1.647605157E7|2013| 12|
+--------------------+----+---+

[35]
0 s
#Visualizar la carga desaprovechada en un rango de fechas de aeropuertos Internacionales a Colombia
spark.sql('select sum(carga_ofrecida - carga_bordo), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Internacional"  and  vul.carga_bordo <> "nan" group by vul.ano,  vul.mes order by ano asc, mes asc ').show(100)

+-----------------------------------+----+---+
|sum((carga_ofrecida - carga_bordo))| ano|mes|
+-----------------------------------+----+---+
|                      5.173206317E7|2010|  1|
|                      4.522164626E7|2010|  2|
|                8.137518055000001E7|2010|  3|
|               5.7261225300000004E7|2010|  4|
|                7.817387627000001E7|2010|  5|
|                5.753510249000001E7|2010|  6|
|                      5.227463391E7|2010|  7|
|                      6.357296492E7|2010|  8|
|                      4.711839593E7|2010|  9|
|               5.9064423749999985E7|2010| 10|
|                9.684909583999999E7|2010| 11|
|               1.1299611522999999E8|2010| 12|
|                      9.824030437E7|2011|  1|
|                      9.853831334E7|2011|  2|
|                9.359848060999998E7|2011|  3|
|                9.614701189999998E7|2011|  4|
|               1.0601822046000001E8|2011|  5|
|                      8.040039576E7|2011|  6|
|                8.757095592999999E7|2011|  7|
|                      6.549565806E7|2011|  8|
|                7.843061324000001E7|2011|  9|
|                7.600265425999999E7|2011| 10|
|                      7.725756469E7|2011| 11|
|                8.941251414000002E7|2011| 12|
|                9.432828519000001E7|2012|  1|
|                7.856682198999998E7|2012|  2|
|                8.668998741999999E7|2012|  3|
|                9.270638188999996E7|2012|  4|
|                      8.924741188E7|2012|  5|
|                      1.035766708E8|2012|  6|
|                     1.0840550174E8|2012|  7|
|                      9.104578136E7|2012|  8|
|                     1.1383488951E8|2012|  9|
|                     1.2357486432E8|2012| 10|
|                     1.1603051542E8|2012| 11|
|                      1.111906144E8|2012| 12|
|               1.0991310969999999E8|2013|  1|
|                      7.952276012E7|2013|  2|
|               1.0214196645000002E8|2013|  3|
|               1.5867602314000002E8|2013|  4|
|                     1.4905963023E8|2013|  5|
|               1.1106745624000001E8|2013|  6|
|                     1.1240480781E8|2013|  7|
|                8.669096238000001E7|2013|  8|
|                      9.182402302E7|2013|  9|
|               1.0880657265999998E8|2013| 10|
|                8.656550665999998E7|2013| 11|
|               1.0423506235000001E8|2013| 12|
+-----------------------------------+----+---+

[38]
0 s
#Visualizar el número de puestos desaprovechados en un rango de fechas de aeropuertos Internacionales a Colombia
spark.sql('select sum(sillas - pasajeros), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Internacional"  and  vul.pasajeros <> "nan" and sillas <> "nan" group by vul.ano,  vul.mes order by ano asc, mes asc ').show(100)


+-------------------------+----+---+
|sum((sillas - pasajeros))| ano|mes|
+-------------------------+----+---+
|                 433175.0|2010|  1|
|                 502540.0|2010|  2|
|                 535321.0|2010|  3|
|                 576073.0|2010|  4|
|                 645507.0|2010|  5|
|                 419253.0|2010|  6|
|                 328342.0|2010|  7|
|                 352131.0|2010|  8|
|                 385736.0|2010|  9|
|                 392188.0|2010| 10|
|                 411316.0|2010| 11|
|                 419584.0|2010| 12|
|                 389754.0|2011|  1|
|                 427552.0|2011|  2|
|                 525006.0|2011|  3|
|                 480047.0|2011|  4|
|                 539727.0|2011|  5|
|                 335511.0|2011|  6|
|                 305402.0|2011|  7|
|                 327780.0|2011|  8|
|                 386903.0|2011|  9|
|                 412524.0|2011| 10|
|                 388319.0|2011| 11|
|                 364004.0|2011| 12|
|                 462600.0|2012|  1|
|                 453349.0|2012|  2|
|                 506139.0|2012|  3|
|                 564234.0|2012|  4|
|                 553112.0|2012|  5|
|                 462053.0|2012|  6|
|                 464441.0|2012|  7|
|                 365439.0|2012|  8|
|                 409326.0|2012|  9|
|                 458819.0|2012| 10|
|                 417760.0|2012| 11|
|                 425236.0|2012| 12|
|                 483748.0|2013|  1|
|                 357415.0|2013|  2|
|                 421201.0|2013|  3|
|                 767281.0|2013|  4|
|                 579027.0|2013|  5|
|                 492357.0|2013|  6|
|                 479702.0|2013|  7|
|                 439325.0|2013|  8|
|                 366431.0|2013|  9|
|                 450551.0|2013| 10|
|                 357655.0|2013| 11|
|                 351656.0|2013| 12|
+-------------------------+----+---+

[40]
0 s
#Visualizar el porcentaje de cobertura Internacional, por rango de fechas, nacional o regional por departamentos de Colombia

spark.sql('select count(aer.departamento)/sum(pasajeros), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Internacional"  and  vul.pasajeros <> "nan"  group by vul.ano,  vul.mes order by ano asc, mes asc ').show(100)
+--------------------------------------+----+---+
|(count(departamento) / sum(pasajeros))| ano|mes|
+--------------------------------------+----+---+
|                  5.560352722610356E-4|2010|  1|
|                  6.998539211321296E-4|2010|  2|
|                  7.129327875609729E-4|2010|  3|
|                  8.032240715777416E-4|2010|  4|
|                  6.888729778130911E-4|2010|  5|
|                  6.906517023569697E-4|2010|  6|
|                  6.306829992938738E-4|2010|  7|
|                  6.137345581388638E-4|2010|  8|
|                  7.408623766351891E-4|2010|  9|
|                  5.817811110229869E-4|2010| 10|
|                  6.395066036133568E-4|2010| 11|
|                  6.945058899536881E-4|2010| 12|
|                  6.980313866929086E-4|2011|  1|
|                   6.84741124701576E-4|2011|  2|
|                  6.595405575308689E-4|2011|  3|
|                   6.68880538703985E-4|2011|  4|
|                  6.525973374028634E-4|2011|  5|
|                  7.876800997728126E-4|2011|  6|
|                  5.945617913847355E-4|2011|  7|
|                  7.707183438323526E-4|2011|  8|
|                  7.236230607937511E-4|2011|  9|
|                  6.810321035768014E-4|2011| 10|
|                  6.239392745068524E-4|2011| 11|
|                  5.689932323440419E-4|2011| 12|
|                   5.07479412324937E-4|2012|  1|
|                  6.110633147735189E-4|2012|  2|
|                  6.574243561483714E-4|2012|  3|
|                  6.274756794421812E-4|2012|  4|
|                  7.246536459248206E-4|2012|  5|
|                  6.021101722283899E-4|2012|  6|
|                  4.806987744609023E-4|2012|  7|
|                  6.043205773779516E-4|2012|  8|
|                  5.579015443617596E-4|2012|  9|
|                  5.807539837872846E-4|2012| 10|
|                  5.721632653891575E-4|2012| 11|
|                  5.131051725665987E-4|2012| 12|
|                  5.250719481498572E-4|2013|  1|
|                  6.601657331510596E-4|2013|  2|
|                  7.169756532992531E-4|2013|  3|
|                  4.581611252020725E-4|2013|  4|
|                  4.277350771628830...|2013|  5|
|                  5.350278466486127E-4|2013|  6|
|                  5.359300920330947E-4|2013|  7|
|                  5.792497098532985E-4|2013|  8|
|                  6.196056892404422E-4|2013|  9|
|                  5.426979555916775E-4|2013| 10|
|                  5.927419936320017E-4|2013| 11|
|                  6.723052144537546E-4|2013| 12|
+--------------------------------------+----+---+

[43]
1 s
#Visualizar el número de pasajeros transportados en un rango de fechas de aeropuertos Nacionales de Colombia

spark.sql('select  aer.departamento,  sum(pasajeros), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Nacional"  and  vul.pasajeros <> "nan"  group by vul.ano,  vul.mes, aer.departamento order by ano asc, mes asc ').show(100)
+----------------+--------------+----+---+
|    departamento|sum(pasajeros)| ano|mes|
+----------------+--------------+----+---+
|       Santander|       19600.0|2010|  1|
|         Caquetá|        1779.0|2010|  1|
|           Cauca|        8385.0|2010|  1|
|           Cesar|       13412.0|2010|  1|
|        Casanare|       10729.0|2010|  1|
|          Arauca|        7841.0|2010|  1|
| Valle del Cauca|         498.0|2010|  1|
|            Meta|        3787.0|2010|  1|
|        Putumayo|        7406.0|2010|  1|
|         Córdoba|       43660.0|2010|  1|
|San Andrés islas|        1316.0|2010|  1|
|       Antioquia|          63.0|2010|  1|
|          Nariño|       20598.0|2010|  1|
|           Chocó|        8622.0|2010|  1|
|          Tolima|        6152.0|2010|  1|
|        Putumayo|        6722.0|2010|  2|
|          Tolima|        6550.0|2010|  2|
|           Chocó|        7486.0|2010|  2|
|San Andrés islas|        1753.0|2010|  2|
|       Santander|       14024.0|2010|  2|
|         Córdoba|       14660.0|2010|  2|
|           Cesar|       19510.0|2010|  2|
| Valle del Cauca|         673.0|2010|  2|
|           Cauca|        9130.0|2010|  2|
|            Meta|        4214.0|2010|  2|
|        Casanare|       14138.0|2010|  2|
|         Caquetá|        2288.0|2010|  2|
|          Nariño|       14040.0|2010|  2|
|          Arauca|        4963.0|2010|  2|
|       Antioquia|         123.0|2010|  2|
|          Tolima|        6942.0|2010|  3|
|         Caquetá|        2964.0|2010|  3|
|           Cesar|       12334.0|2010|  3|
|          Arauca|        2805.0|2010|  3|
|       Antioquia|          61.0|2010|  3|
|        Casanare|       15324.0|2010|  3|
|San Andrés islas|        2144.0|2010|  3|
|         Córdoba|       21090.0|2010|  3|
|       Santander|       14686.0|2010|  3|
|            Meta|        4006.0|2010|  3|
| Valle del Cauca|         619.0|2010|  3|
|           Cauca|        9950.0|2010|  3|
|          Nariño|       15630.0|2010|  3|
|        Putumayo|        9926.0|2010|  3|
|           Chocó|       11184.0|2010|  3|
|           Cesar|       20140.0|2010|  4|
|            Meta|        5585.0|2010|  4|
|       Antioquia|          36.0|2010|  4|
|         Córdoba|       29798.0|2010|  4|
|           Cauca|        5547.0|2010|  4|
|        Putumayo|        9862.0|2010|  4|
|          Arauca|        4397.0|2010|  4|
|        Casanare|       10854.0|2010|  4|
| Valle del Cauca|         825.0|2010|  4|
|         Caquetá|        2777.0|2010|  4|
|           Chocó|        7654.0|2010|  4|
|San Andrés islas|        7749.0|2010|  4|
|       Santander|       13914.0|2010|  4|
|          Nariño|       20457.0|2010|  4|
|          Tolima|       16854.0|2010|  4|
|        Putumayo|        7480.0|2010|  5|
|            Meta|        5056.0|2010|  5|
| Valle del Cauca|         633.0|2010|  5|
|           Chocó|       15542.0|2010|  5|
|       Santander|       37866.0|2010|  5|
|           Cesar|       34314.0|2010|  5|
|          Tolima|       14028.0|2010|  5|
|         Córdoba|       35200.0|2010|  5|
|         Caquetá|        2871.0|2010|  5|
|           Cauca|        5021.0|2010|  5|
|          Nariño|       15803.0|2010|  5|
|San Andrés islas|        4476.0|2010|  5|
|        Casanare|        9636.0|2010|  5|
|          Arauca|        2715.0|2010|  5|
|       Antioquia|          10.0|2010|  5|
|         Caquetá|        4107.0|2010|  6|
|           Chocó|        7974.0|2010|  6|
|       Antioquia|          15.0|2010|  6|
|        Casanare|       15853.0|2010|  6|
|          Nariño|       21327.0|2010|  6|
|           Cesar|       46836.0|2010|  6|
|       Santander|       13738.0|2010|  6|
|          Arauca|        3892.0|2010|  6|
|          Tolima|        6222.0|2010|  6|
|        Putumayo|        5726.0|2010|  6|
| Valle del Cauca|         533.0|2010|  6|
|            Meta|        5109.0|2010|  6|
|         Córdoba|       34943.0|2010|  6|
|           Cauca|        3727.0|2010|  6|
|San Andrés islas|        3319.0|2010|  6|
|            Meta|        5093.0|2010|  7|
|           Cesar|       34270.0|2010|  7|
|       Santander|       14618.0|2010|  7|
| Valle del Cauca|         350.0|2010|  7|
|          Arauca|        3291.0|2010|  7|
|          Nariño|       27600.0|2010|  7|
|          Tolima|        8436.0|2010|  7|
|       Antioquia|          29.0|2010|  7|
|         Córdoba|       29560.0|2010|  7|
|         Caquetá|        3383.0|2010|  7|
+----------------+--------------+----+---+
only showing top 100 rows

[45]
0 s
#Visualizar la carga transportada en un rango de fechas de aeropuertos Nacionales de Colombia

spark.sql('select  aer.departamento,  sum(carga_bordo), ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla where aer.categoria = "Nacional"  and  vul.pasajeros <> "nan"  group by vul.ano,  vul.mes, aer.departamento order by ano asc, mes asc ').show(100)
+----------------+------------------+----+---+
|    departamento|  sum(carga_bordo)| ano|mes|
+----------------+------------------+----+---+
|       Santander|           14076.0|2010|  1|
|         Caquetá|            4958.0|2010|  1|
|           Cauca|           9197.73|2010|  1|
|           Cesar|           20897.2|2010|  1|
|        Casanare|391274.45999999996|2010|  1|
|          Arauca|          89656.08|2010|  1|
| Valle del Cauca|             605.0|2010|  1|
|            Meta|          101492.0|2010|  1|
|        Putumayo|           13184.0|2010|  1|
|         Córdoba|          90928.31|2010|  1|
|San Andrés islas|           14691.0|2010|  1|
|       Antioquia|             144.0|2010|  1|
|          Nariño|           51554.4|2010|  1|
|           Chocó|           20424.8|2010|  1|
|          Tolima|           14962.0|2010|  1|
|        Putumayo|           31790.0|2010|  2|
|          Tolima|           12731.0|2010|  2|
|           Chocó|          19391.18|2010|  2|
|San Andrés islas|           16301.0|2010|  2|
|       Santander|           16158.0|2010|  2|
|         Córdoba|           57240.2|2010|  2|
|           Cesar|           28314.0|2010|  2|
| Valle del Cauca|            6080.0|2010|  2|
|           Cauca|            6821.0|2010|  2|
|            Meta|           57983.0|2010|  2|
|        Casanare|          166583.9|2010|  2|
|         Caquetá|            5788.0|2010|  2|
|          Nariño|           53924.0|2010|  2|
|          Arauca|           73652.0|2010|  2|
|       Antioquia|            5498.0|2010|  2|
|          Tolima|            8819.0|2010|  3|
|         Caquetá|            5607.0|2010|  3|
|           Cesar|           13292.0|2010|  3|
|          Arauca|           45010.0|2010|  3|
|       Antioquia|            3867.0|2010|  3|
|        Casanare|240666.97999999998|2010|  3|
|San Andrés islas|           19271.0|2010|  3|
|         Córdoba|          115268.0|2010|  3|
|       Santander|            7772.0|2010|  3|
|            Meta|          90975.35|2010|  3|
| Valle del Cauca|            1486.0|2010|  3|
|           Cauca|            6180.0|2010|  3|
|          Nariño|         101209.25|2010|  3|
|        Putumayo|           53666.0|2010|  3|
|           Chocó|          40037.76|2010|  3|
|           Cesar|           10598.0|2010|  4|
|            Meta|403807.22000000003|2010|  4|
|       Antioquia|            1025.0|2010|  4|
|         Córdoba|          94939.57|2010|  4|
|           Cauca|            2254.0|2010|  4|
|        Putumayo|43062.880000000005|2010|  4|
|          Arauca|           51252.0|2010|  4|
|        Casanare|         174889.68|2010|  4|
| Valle del Cauca|           4524.32|2010|  4|
|         Caquetá|            6896.0|2010|  4|
|           Chocó|           54070.0|2010|  4|
|San Andrés islas| 97331.76000000001|2010|  4|
|       Santander|           24346.0|2010|  4|
|          Nariño|           65217.0|2010|  4|
|          Tolima|           41894.0|2010|  4|
|        Putumayo|           51900.0|2010|  5|
|            Meta|         232946.36|2010|  5|
| Valle del Cauca|            1254.0|2010|  5|
|           Chocó|          79976.46|2010|  5|
|       Santander|            7250.0|2010|  5|
|           Cesar|          14789.44|2010|  5|
|          Tolima|15008.400000000001|2010|  5|
|         Córdoba|         164837.04|2010|  5|
|         Caquetá|          10637.28|2010|  5|
|           Cauca|            3262.0|2010|  5|
|          Nariño|          102070.6|2010|  5|
|San Andrés islas|          69889.64|2010|  5|
|        Casanare|          52130.16|2010|  5|
|          Arauca|           37260.0|2010|  5|
|       Antioquia|            1000.0|2010|  5|
|         Caquetá|            9977.0|2010|  6|
|           Chocó|           51152.0|2010|  6|
|       Antioquia|             256.0|2010|  6|
|        Casanare|          224338.0|2010|  6|
|          Nariño|          65308.74|2010|  6|
|           Cesar|           11108.0|2010|  6|
|       Santander|            8266.0|2010|  6|
|          Arauca|           59437.0|2010|  6|
|          Tolima|            7348.0|2010|  6|
|        Putumayo|           14516.0|2010|  6|
| Valle del Cauca|            3457.6|2010|  6|
|            Meta|          250668.2|2010|  6|
|         Córdoba|          102685.3|2010|  6|
|           Cauca|            3101.0|2010|  6|
|San Andrés islas|           31461.0|2010|  6|
|            Meta|         223124.06|2010|  7|
|           Cesar|           17928.0|2010|  7|
|       Santander|           41377.2|2010|  7|
| Valle del Cauca|            2159.0|2010|  7|
|          Arauca|           35231.7|2010|  7|
|          Nariño|         130931.52|2010|  7|
|          Tolima|            8836.5|2010|  7|
|       Antioquia|             329.0|2010|  7|
|         Córdoba|          112405.0|2010|  7|
|         Caquetá|           15691.5|2010|  7|
+----------------+------------------+----+---+
only showing top 100 rows

[57]
0 s
#Visualizar la cantidad de pasajeros salientes y entrantes a través del tiempo por departamentos de Colombia
spark.sql('select  count(vul.tipo_vuelo), vul.tipo_vuelo, aer.departamento,  ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla  group by vul.ano,  vul.mes, vul.tipo_vuelo, aer.departamento order by ano asc, mes asc ').show(100)
+-----------------+----------+------------------+----+---+
|count(tipo_vuelo)|tipo_vuelo|      departamento| ano|mes|
+-----------------+----------+------------------+----+---+
|               11|         R|            Arauca|2010|  1|
|                1|         T|          Guaviare|2010|  1|
|                2|         R|        La Guajira|2010|  1|
|                8|         R|         Magdalena|2010|  1|
|               12|         T|             Cesar|2010|  1|
|               64|         T|             Huila|2010|  1|
|                8|         R|           Guainía|2010|  1|
|                2|         R|          Guaviare|2010|  1|
|              374|         R|      Bogotá, D.C.|2010|  1|
|               12|         R|             Sucre|2010|  1|
|               16|         R|  San Andrés islas|2010|  1|
|                3|         C|   Valle del Cauca|2010|  1|
|               24|         R|              Meta|2010|  1|
|                7|         R|           Vichada|2010|  1|
|                3|         R|         Antioquia|2010|  1|
|                1|         A|            Nariño|2010|  1|
|                8|         C|             Chocó|2010|  1|
|               39|         T|          Casanare|2010|  1|
|               15|         R|           Caquetá|2010|  1|
|               19|         R|          Casanare|2010|  1|
|               46|         R|   Valle del Cauca|2010|  1|
|                1|         T|           Vichada|2010|  1|
|                8|         R|             Cesar|2010|  1|
|                6|         A|         Magdalena|2010|  1|
|                6|         T|           Bolívar|2010|  1|
|                4|         T|           Guainía|2010|  1|
|                4|         R|            Tolima|2010|  1|
|               47|         T|              Meta|2010|  1|
|               20|         R|             Huila|2010|  1|
|                2|         T|         Magdalena|2010|  1|
|                7|         A|  San Andrés islas|2010|  1|
|               22|         A|           Bolívar|2010|  1|
|               66|         A|      Bogotá, D.C.|2010|  1|
|               15|         R|          Putumayo|2010|  1|
|               23|         R|             Chocó|2010|  1|
|               23|         R|            Nariño|2010|  1|
|               14|         R|           Córdoba|2010|  1|
|                1|         T|      Cundinamarca|2010|  1|
|                4|         T|             Cauca|2010|  1|
|               14|         R|            Vaupés|2010|  1|
|                6|         C|  San Andrés islas|2010|  1|
|               30|         T|          Putumayo|2010|  1|
|                3|         T|Norte de Santander|2010|  1|
|                6|         T|           Córdoba|2010|  1|
|               56|         R|           Bolívar|2010|  1|
|                8|         T|  San Andrés islas|2010|  1|
|               13|         R|             Cauca|2010|  1|
|                3|         T|            Vaupés|2010|  1|
|               21|         T|            Arauca|2010|  1|
|               59|         R|Norte de Santander|2010|  1|
|               39|         T|             Chocó|2010|  1|
|                6|         C|      Bogotá, D.C.|2010|  1|
|               26|         R|         Santander|2010|  1|
|               14|         T|   Valle del Cauca|2010|  1|
|               10|         T|             Sucre|2010|  1|
|                2|         A|        La Guajira|2010|  1|
|               27|         T|            Tolima|2010|  1|
|                8|         T|            Nariño|2010|  1|
|               10|         T|         Santander|2010|  1|
|               25|         T|           Caquetá|2010|  1|
|              102|         T|      Bogotá, D.C.|2010|  1|
|               13|         R|          Casanare|2010|  2|
|               17|         R|              Meta|2010|  2|
|              228|         T|      Bogotá, D.C.|2010|  2|
|                5|         T|          Guaviare|2010|  2|
|                2|         T|      Cundinamarca|2010|  2|
|                4|         R|            Tolima|2010|  2|
|               12|         R|           Guainía|2010|  2|
|               22|         R|             Huila|2010|  2|
|               10|         C|             Chocó|2010|  2|
|                2|         T|            Boyacá|2010|  2|
|               15|         T|           Bolívar|2010|  2|
|               14|         R|            Arauca|2010|  2|
|               35|         T|             Cesar|2010|  2|
|                9|         R|           Córdoba|2010|  2|
|               10|         T|           Córdoba|2010|  2|
|                1|         A|         Magdalena|2010|  2|
|               50|         R|           Bolívar|2010|  2|
|                3|         T|            Vaupés|2010|  2|
|               17|         R|          Putumayo|2010|  2|
|                2|         R|         Antioquia|2010|  2|
|               15|         T|             Cauca|2010|  2|
|                2|         T|  San Andrés islas|2010|  2|
|               10|         T|         Magdalena|2010|  2|
|               38|         T|            Tolima|2010|  2|
|               16|         T|         Santander|2010|  2|
|               16|         R|         Santander|2010|  2|
|                4|         C|      Bogotá, D.C.|2010|  2|
|                8|         R|             Cesar|2010|  2|
|               41|         T|            Arauca|2010|  2|
|                8|         R|           Vichada|2010|  2|
|                5|         T|         Antioquia|2010|  2|
|               66|         T|             Huila|2010|  2|
|                3|         T|        La Guajira|2010|  2|
|              392|         R|      Bogotá, D.C.|2010|  2|
|                5|         C|  San Andrés islas|2010|  2|
|               30|         T|             Chocó|2010|  2|
|                4|         R|             Sucre|2010|  2|
|               16|         R|  San Andrés islas|2010|  2|
|               42|         T|          Casanare|2010|  2|
+-----------------+----------+------------------+----+---+
only showing top 100 rows

[61]
1 s
#Visualizar la cantidad de carga aérea saliente y entrante a través del tiempo por departamentos de Colombia
spark.sql('select sum(vul.carga_bordo), count(vul.tipo_vuelo), vul.tipo_vuelo, aer.departamento , ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla  group by vul.carga_bordo, vul.ano,  vul.mes, vul.tipo_vuelo,  aer.departamento  ').show(100)

+------------------+-----------------+----------+------------------+----+---+
|  sum(carga_bordo)|count(tipo_vuelo)|tipo_vuelo|      departamento| ano|mes|
+------------------+-----------------+----------+------------------+----+---+
|             300.0|                1|         T|          Putumayo|2011| 11|
|             450.0|                3|         T|              Meta|2012| 11|
|            5000.0|                2|         T|            Arauca|2010|  9|
|               0.0|               21|         T|   Valle del Cauca|2013| 11|
|           28536.0|                4|         R|            Nariño|2011|  3|
|          104880.0|                4|         R|           Bolívar|2010|  1|
|           35362.0|                2|         R|   Valle del Cauca|2012|  2|
|            2500.0|                5|         T|            Arauca|2013|  3|
|             270.0|                1|         T|              Meta|2011| 12|
|               0.0|               12|         T|   Valle del Cauca|2011| 10|
|               2.0|                2|         R|            Arauca|2011|  8|
|              85.8|                1|         T|          Casanare|2011|  8|
|            3400.0|                2|         T|         Santander|2013|  4|
|             240.0|                2|         T|           Córdoba|2010|  9|
|           16200.0|                2|         T|           Caquetá|2013|  9|
|               0.0|               10|         T|           Bolívar|2011|  9|
|           10568.0|                2|         R|         Magdalena|2010|  2|
|               0.0|               13|         T|             Cesar|2012|  2|
|               0.0|               18|         T|             Cesar|2011|  3|
|            1400.0|                4|         T|            Nariño|2010| 12|
|            4976.0|                4|         R|           Bolívar|2011|  2|
|             257.4|                2|         T|             Sucre|2012| 11|
|             406.0|                1|         T|             Chocó|2011|  2|
|             144.0|                4|         T|         Santander|2013| 11|
|            115.83|                3|         T|Norte de Santander|2013| 12|
|57.199999999999996|                1|         T|             Huila|2013|  2|
|           26560.0|                2|         T|  San Andrés islas|2011|  9|
|           25040.0|                2|         R|             Cesar|2013| 11|
|           2553.98|                2|         T|      Bogotá, D.C.|2013| 12|
|436.79999999999995|                3|         T|Norte de Santander|2012|  2|
|           20000.0|                2|         T|         Magdalena|2010|  7|
|            437.58|                2|         T|      Bogotá, D.C.|2011|  5|
| 866.5799999999999|                2|         R|      Bogotá, D.C.|2013|  9|
|             257.4|                2|         T|      Bogotá, D.C.|2012|  4|
|            7480.0|                4|         R|          Putumayo|2010|  2|
|              72.8|                1|         T|              Meta|2013| 11|
|3148.8599999999997|                2|         R|      Bogotá, D.C.|2010|  5|
|           6319.04|                1|         R|   Valle del Cauca|2011|  3|
|             800.0|                1|         R|          Guaviare|2010|  2|
|             734.0|                1|         R|         Magdalena|2012|  4|
|               0.0|                1|         A|   Valle del Cauca|2012|  5|
|            4476.0|                2|         T|            Boyacá|2012|  5|
|           20832.0|                2|         R|      Bogotá, D.C.|2012|  9|
|           73836.0|                2|         R|      Bogotá, D.C.|2013| 10|
|            3874.0|                2|         T|              Meta|2011|  2|
|           98640.0|                4|         R|      Bogotá, D.C.|2010| 12|
|               0.0|               62|         R|      Bogotá, D.C.|2011|  1|
|            5144.0|                4|         R|      Bogotá, D.C.|2010|  4|
|            1500.0|                3|         T|            Arauca|2012| 10|
|             562.0|                2|         T|          Casanare|2012|  7|
|            1332.0|                2|         T|             Huila|2013| 12|
|              22.0|               11|         T|          Casanare|2012|  8|
|            5364.0|                4|         T|             Chocó|2013| 12|
|             400.0|                4|         T|   Valle del Cauca|2013| 12|
|               0.0|                5|         T|            Tolima|2012|  9|
|            5040.0|                2|         T|      Bogotá, D.C.|2011|  8|
|            4500.0|                3|         R|   Valle del Cauca|2011|  6|
|             120.0|                2|         R|      Bogotá, D.C.|2011|  3|
|             543.0|                1|         T|           Córdoba|2012|  1|
|             320.0|                2|         T|             Huila|2010| 11|
|            8100.0|                4|         R|      Bogotá, D.C.|2013|  6|
|              62.0|                2|         T|             Cauca|2010|  7|
|            5202.0|                6|         T|             Chocó|2012|  2|
|             130.0|                2|         T|              Meta|2013|  5|
|            1920.0|                2|         R|      Bogotá, D.C.|2010|  5|
|            5916.0|                4|         R|             Huila|2011|  1|
|             550.0|                5|         T|          Casanare|2011|  2|
|          115112.0|                2|         R|   Valle del Cauca|2010|  8|
|           77104.0|                4|         R|      Bogotá, D.C.|2011|  2|
|          102840.0|                1|         R|           Vichada|2010|  9|
|           97788.0|                4|         R|      Bogotá, D.C.|2010| 11|
|            4800.0|               24|         T|      Bogotá, D.C.|2013|  3|
|           11756.0|                4|         R|      Bogotá, D.C.|2010|  6|
|             180.0|                2|         T|              Meta|2012| 10|
|             740.0|                2|         T|      Cundinamarca|2012|  7|
|             286.0|                2|         T|             Huila|2013| 11|
|           66752.0|                4|         R|      Bogotá, D.C.|2010|  8|
|             910.0|                1|         T|              Meta|2013|  1|
|            3000.0|                1|         T|            Tolima|2011|  5|
|             106.0|                2|         R|   Valle del Cauca|2011|  9|
|              48.0|                4|         T|             Huila|2011|  4|
|             357.5|                1|         T|         Magdalena|2011|  3|
|            1280.0|                2|         R|            Nariño|2011|  7|
|           26776.0|                2|         R|          Casanare|2011|  9|
|             304.0|                4|         R|      Bogotá, D.C.|2010|  2|
|             240.0|                2|         A|      Bogotá, D.C.|2010| 12|
|            1376.0|                2|         R|      Bogotá, D.C.|2013|  2|
|            1400.0|               14|         T|      Bogotá, D.C.|2013|  3|
|             848.0|                2|         T|             Chocó|2011| 11|
|             120.0|                4|         T|           Guainía|2013|  2|
|            2532.0|                3|         T|Norte de Santander|2012|  8|
|           13914.0|                2|         R|      Bogotá, D.C.|2013|  7|
|              50.0|                5|         T|          Casanare|2010|  6|
|          389312.0|                4|         R|      Bogotá, D.C.|2010|  2|
|            1020.0|                2|         T|          Putumayo|2010|  9|
|             143.0|                2|         T|             Chocó|2011|  3|
|           17460.0|                2|         R|      Bogotá, D.C.|2013| 12|
|             300.0|                2|         T|      Cundinamarca|2012|  6|
|           29752.0|                2|         R|           Bolívar|2011|  5|
|               0.0|                4|         A|           Bolívar|2012|  7|
+------------------+-----------------+----------+------------------+----+---+
only showing top 100 rows

[65]
1 s
#Visualizar la relación entre las características de infraestructura de cada aeropuerto y el número de vuelos
spark.sql('select sum(vul.pasajeros), aer.departamento , aer.categoria, aer.longitud_pista, aer.ancho_pista, aer.pbmo, aer.elevacion,  ano, mes from vuelos vul inner join aeropuertos aer on vul.origen = aer.sigla  group by vul.pasajeros, vul.ano,  vul.mes,   aer.departamento, aer.categoria, aer.longitud_pista, aer.ancho_pista, aer.pbmo, aer.elevacion ').show(100)

+--------------+------------------+-------------+--------------+-----------+-------+---------+----+---+
|sum(pasajeros)|      departamento|    categoria|longitud_pista|ancho_pista|   pbmo|elevacion| ano|mes|
+--------------+------------------+-------------+--------------+-----------+-------+---------+----+---+
|           4.0|           Córdoba|     Nacional|        1860.0|       35.0|    nan|     19.0|2011|  3|
|          12.0|          Casanare|     Nacional|        2250.0|       30.0|    nan|   1016.0|2011| 12|
|        2248.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  7|
|         427.0|         Magdalena|Internacional|        1700.0|       40.0|    nan|     22.0|2011|  1|
|           2.0|Norte de Santander|Internacional|        2320.0|       45.0|    nan|   1027.0|2011|  8|
|          11.0|      Cundinamarca|    Aeródromo|        1720.0|       20.0| 7000.0|   8386.0|2012|  7|
|        1408.0|            Boyacá|    Aeródromo|        1500.0|       18.0|10000.0|    617.0|2013|  4|
|         368.0|              Meta|     Nacional|        1940.0|       30.0|    nan|   1366.0|2013|  8|
|           1.0|           Guainía|    Aeródromo|        1100.0|       22.0|25000.0|    312.0|2011| 10|
|          20.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2011|  1|
|          20.0|          Casanare|    Aeródromo|         740.0|       15.0| 3500.0|    430.0|2011|  1|
|         484.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  2|
|          12.0|   Valle del Cauca|Internacional|        3000.0|       45.0|    nan|   3174.0|2013|  5|
|           6.0|         Santander|     Nacional|        1800.0|       45.0|61100.0|    414.0|2012| 11|
|         350.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2011|  5|
|        2444.0|   Valle del Cauca|Internacional|        3000.0|       45.0|    nan|   3174.0|2010|  5|
|           4.0|             Cauca|     Regional|        1300.0|       16.0|    nan|    164.0|2012|  4|
|         420.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2013| 11|
|          16.0|         Santander|     Nacional|        1800.0|       45.0|61100.0|    414.0|2013|  8|
|          48.0|          Putumayo|     Regional|        1300.0|       20.0|    nan|    397.0|2011|  6|
|          54.0|           Vichada|     Regional|        1800.0|       30.0|    nan|   1915.0|2013|  3|
|           5.0|           Vichada|     Regional|        1800.0|       30.0|    nan|   1915.0|2013|  4|
|           6.0|           Caquetá|     Regional|        1500.0|       26.0|    nan|    875.0|2011|  2|
|        5427.0|  San Andrés islas|Internacional|        2380.0|       36.0|    nan|     18.0|2010|  8|
|           3.0|            Arauca|     Nacional|        2100.0|       30.0|    nan|    418.0|2010|  6|
|       10536.0|   Valle del Cauca|Internacional|        3000.0|       45.0|    nan|   3174.0|2013| 12|
|          32.0|             Chocó|     Nacional|        1300.0|       30.0|63196.0|    192.0|2013|  9|
|          48.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2013|  3|
|           NaN|           Caquetá|     Regional|        1500.0|       26.0|    nan|    875.0|2011|  2|
|        2084.0|  San Andrés islas|Internacional|        2380.0|       36.0|    nan|     18.0|2012| 11|
|          30.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2012| 11|
|           4.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  5|
|        7130.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2013|  5|
|           0.0|             Sucre|     Regional|        1430.0|       22.0|    nan|    519.0|2013|  5|
|           0.0|           Vichada|     Regional|        1800.0|       30.0|    nan|   1915.0|2011|  3|
|          80.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2013|  9|
|        3970.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2011|  3|
|       27980.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2011|  9|
|           0.0|            Arauca|     Regional|         800.0|       30.0|    nan|    678.0|2011|  6|
|           5.0|          Casanare|     Nacional|        2250.0|       30.0|    nan|   1016.0|2010|  6|
|       13108.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2013|  7|
|           4.0|            Arauca|     Regional|        2000.0|       30.0|33112.0|   1199.0|2010|  9|
|         478.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010| 10|
|           2.0|            Boyacá|    Aeródromo|        1500.0|       18.0|10000.0|    617.0|2013| 10|
|           7.0|      Cundinamarca|    Aeródromo|        1720.0|       20.0| 7000.0|   8386.0|2013|  5|
|          84.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010| 11|
|         264.0|           Córdoba|     Nacional|        1860.0|       35.0|    nan|     19.0|2013|  8|
|          54.0|            Nariño|Internacional|        1770.0|       28.0|    nan|   9740.0|2012|  9|
|           4.0|            Arauca|    Aeródromo|        1122.0|       18.0|12202.0|    336.0|2011|  8|
|           8.0|      Cundinamarca|    Aeródromo|        1720.0|       20.0| 7000.0|   8386.0|2013| 11|
|         644.0|             Chocó|     Nacional|        1300.0|       30.0|63196.0|    192.0|2010| 11|
|       14858.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  2|
|           6.0|              Meta|     Nacional|        1940.0|       30.0|    nan|   1366.0|2010|  3|
|          12.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2011|  4|
|           3.0|              Meta|     Nacional|        1940.0|       30.0|    nan|   1366.0|2012|  8|
|       10860.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2012| 12|
|          80.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2012|  4|
|         624.0|             Cauca|     Regional|        1300.0|       16.0|    nan|    164.0|2013|  8|
|       19450.0|Norte de Santander|Internacional|        1920.0|       45.0|    nan|   1027.0|2012|  5|
|           4.0|          Casanare|    Aeródromo|         640.0|       18.0| 3500.0|    335.0|2013|  2|
|          37.0|          Putumayo|     Regional|        1300.0|       20.0|    nan|    397.0|2012|  1|
|           NaN|  San Andrés islas|     Nacional|        1050.0|       18.0|    nan|     10.0|2013|  4|
|          16.0|  San Andrés islas|Internacional|        2380.0|       36.0|    nan|     18.0|2010|  5|
|          92.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  2|
|         903.0|  San Andrés islas|Internacional|        2380.0|       36.0|    nan|     18.0|2010|  5|
|         964.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  4|
|         210.0|           Bolívar|Internacional|        2380.0|       45.0|    nan|      7.0|2010|  6|
|        2276.0|         Santander|     Nacional|        1800.0|       45.0|61100.0|    414.0|2010|  4|
|         614.0|            Nariño|     Nacional|        1600.0|       30.0|    nan|     10.0|2010| 11|
|        1300.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  4|
|         336.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  5|
|         408.0|Norte de Santander|Internacional|        1920.0|       45.0|    nan|   1027.0|2010|  8|
|         775.0|             Cauca|     Regional|        1300.0|       16.0|    nan|    164.0|2010| 12|
|         516.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2010|  1|
|         121.0|Norte de Santander|     Regional|        1200.0|       30.0|19000.0|   3850.0|2010|  2|
|        1256.0|          Putumayo|     Nacional|        1485.0|       25.0|33112.0|    809.0|2010|  6|
|         844.0|          Putumayo|     Nacional|        1485.0|       25.0|33112.0|    809.0|2010|  1|
|       14120.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  6|
|        1430.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  5|
|          10.0|          Casanare|     Nacional|        2250.0|       30.0|    nan|   1016.0|2010| 10|
|           4.0|             Chocó|     Nacional|        1300.0|       30.0|63196.0|    192.0|2010|  1|
|           4.0|           Caquetá|     Regional|        1500.0|       26.0|    nan|    875.0|2010|  7|
|         112.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  7|
|           0.0|           Caquetá|     Nacional|        1500.0|       30.0|    nan|    803.0|2010|  6|
|           4.0|            Tolima|     Nacional|        1800.0|       30.0|    nan|   3114.0|2010|  8|
|           7.0|            Tolima|     Nacional|        1800.0|       30.0|    nan|   3114.0|2010|  4|
|          17.0|           Caquetá|     Regional|        1500.0|       26.0|    nan|    875.0|2010| 11|
|          40.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2010|  2|
|           4.0|   Valle del Cauca|     Nacional|        1200.0|       30.0|    nan|     44.0|2010|  5|
|         366.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2010|  4|
|          26.0|             Huila|Internacional|        1600.0|       40.0|    nan|   1464.0|2010|  4|
|           6.0|            Nariño|     Nacional|        1600.0|       30.0|    nan|     10.0|2010|  4|
|           6.0|             Sucre|     Regional|        1350.0|       16.0|12202.0|     15.0|2010|  8|
|          26.0|          Casanare|     Nacional|        2250.0|       30.0|    nan|   1016.0|2010| 10|
|           0.0|             Cauca|     Nacional|        1910.0|       40.0|    nan|   5669.0|2010|  6|
|          52.0|             Chocó|     Nacional|        1300.0|       30.0|63196.0|    192.0|2010|  6|
|          12.0|         Magdalena|    Aeródromo|        1067.0|       20.0| 3500.0|     86.0|2010| 11|
|          10.0|           Caquetá|     Nacional|        1500.0|       30.0|    nan|    803.0|2010|  6|
|          32.0|             Chocó|     Nacional|        1300.0|       30.0|63196.0|    192.0|2011|  3|
|        1826.0|      Bogotá, D.C.|Internacional|        3800.0|       60.0|    nan|   8356.0|2011| 11|
+--------------+------------------+-------------+--------------+-----------+-------+---------+----+---+
only showing top 100 rows

[ ]

check
1 s
se ejecutó 15:36
sqlQuery, hint
Se guardó la información de la cuenta de GitHub en tu Google Drive.
