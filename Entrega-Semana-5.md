Entregable1. Implementar un análisis OLAP, de los propuestos por el cliente.

Parte1. Describir el proceso que siguió para construir el análisis OLAP seleccionado, incluir los retos que tuvo que afrontar y las decisiones más importantes que tuvo que tomar.

R: Se implementa un cubo OLAP, construido mediante las herramientas de Sql Server y Visual studio 2019, lógicamente tenemos un modelo estrella por detras que soporta este cubo la información provista por el cliente, también se desarrollaron las diferentes medidas para nuestros indicadores o cálculos

## 1. Paso subir nuestros datos a un modelo stage tal y como vienen de la fuente:

Para lo cual quedaron a pesar que no deben ser usado de esta manera 2 tablas con los datos crudos(solo con cierta limpieza desde python), debi tomar la decision de terminar de limpiar los datos en sql y llevarlos limpios a la bodega.

![Tablas STAGE](https://github.com/cftorresg/datos/blob/main/Stage.png)


## 2. Realizar las ETLs necesarias para insertar nuestros datos en nuestro modelo estrella antes propuesto.

Se realizan las etls necesarias para subir los datos a nuestro modelo estrella propuesto, en esto debemos ser muy cuidadosos dado que necesitaremos cruzar los datos de forma adecuada tener en cuenta las llaves de negocio de los datos y las llaves subrogadas para que nuestra información quede bien relacionada.

aca debi tomar de como relacionar los datos para que las llaves subrogadas quedaran bien en la insercion entonces tome el codigo la sigla del aeropuerto

![Modelo Estrella](https://github.com/cftorresg/datos/blob/main/Estrella.PNG)


## 3.Luego de tener nuestros datos cargados en nuestro modelo Estrella Realizamos nuestro cubo

Se realizo primero la instalación de las herramientas necesarias para hacer nuestro cubo, luego de esto se conecta a la fuente de datos y empezamos a importar nuestras tablas del modelo estrella, luego generamos las relaciones entre las dimensiones y la tabla de hechos.

aca debi tomar la decision si es un cubo tabular o multidimensional, debi averiguar muy bien el detalle o diferencias entre los 2

![Olap Cube](https://github.com/cftorresg/datos/blob/main/cubo1.png)

## 4. Realizamos las medidas necesarias que tenga nuestro cubo para contestar las preguntas de negocio.

![Medidas Realizadas](https://github.com/cftorresg/datos/blob/main/medidas.PNG)

## Parte2. Explicar cómo el resultado del análisis soporta los objetivos de la organización. En este punto debe definir la empresa u organización a la que le está realizando el análisis.

En general este tipo de modelos nos permite soportar los objetivos de la organización dado que las personas dentro de la misma pueden tomar decisiones informadas con datos. como por ejemplo los conteos de numero de pasajeros por aeropuertos por fechas, etc también se pueden observar tendencias en los datos dado que podremos consolidar muchos anos en una sola base de datos, también otra parte importante es el tema de la carga también pueden ver tendencias y tomar mejores decisiones.


## Parte3. Describir dos decisiones o acciones que puede tomar un analista en el negocio con la información brindada en el análisis implementado.

una decisión o acción que se podría tomar es aprovechar mas es el movimiento de carga dado que existe una brecha entre la carga ofrecida y la carga a bordo, podrían mejorarse las tarifas respecto a esa demanda y mantener una demanda mas constante durante el año.

otra acción es revisar es la demanda de sillas vs pasajeros en las diferentes épocas del año de pronto una decisión es utilizar flotas con mas sillas en épocas del año con mayor demanda.

## Parte4. Enunciar un nuevo análisis que es posible realizar con el OLAP construido.

un nuevo análisis que podríamos es por meses el movimiento de personas y de carga entre las elevaciones,PBMO, Ancho de pista y características propias de los aeropuertos de origen y destino.

## Entregable2. Crear un cubo OLAP para consumir los datos que va a utilizar en el análisis sobre excel.
## El archivo excel donde creó el análisis OLAP.
## Backup de la base de datos utilizada.


[Vuelos DWH](https://github.com/cftorresg/datos/blob/main/Vuelos_Datawarehouse.bak)

[Vuelos Olap](https://github.com/cftorresg/datos/blob/main/OLAPVUELOS.abf)

[Archivo de Excel Con el analisis](https://github.com/cftorresg/datos/blob/main/Semana5AnalisisdeVuelos.xlsx)

VIDEO:

[VIDEO](https://www.youtube.com/watch?v=W-GVcA_1r5U)








