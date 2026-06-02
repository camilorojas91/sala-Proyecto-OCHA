# Proyecto OCHA - ETL Kobo

Proyecto reducido a un unico flujo: descargar informacion desde KoboToolbox, limpiar la base y crear `data/processed`.

## Configuracion

El archivo `.Renviron` debe contener:

```text
KOBO_TOKEN=tu_token
KOBO_FORM_UID=aJTkrwaE7HKQ7rZ83JTU9i
KOBO_API_URL=https://eu.kobotoolbox.org
KOBO_PAGE_SIZE=1000
```

`KOBO_TOKEN` no debe guardarse dentro de scripts R.

## Ejecucion

Abrir RStudio en este proyecto y correr:

```r
install.packages(c("httr", "jsonlite", "janitor", "lubridate", "readr", "readxl", "dplyr"))
source("scripts/etl_kobo_processed.R")
```

## Salidas

El script crea estos archivos:

```text
data/processed/base_kobo_processed.rds
data/processed/base_kobo_processed.csv
data/processed/diccionario_kobo.csv
data/processed/resumen_calidad_kobo.csv
```

El XLSForm ubicado en `trabajo/` se usa, si existe, para agregar etiquetas legibles a las variables de seleccion.
