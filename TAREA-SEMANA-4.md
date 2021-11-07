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
4.En el modelo multidimensional podremos hacer unas pruebas antes de generar tableros de control o cubos intentando responder las preguntas de negocio con la información que tenemos en el modelo, multidimensional

![](https://github.com/cftorresg/datos/blob/main/procesodecarga.PNG)

