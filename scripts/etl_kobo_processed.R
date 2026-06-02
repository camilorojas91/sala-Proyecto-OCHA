#!/usr/bin/env Rscript
# Proyecto OCHA - ETL unico hasta base procesada
#
# Ejecutar desde la raiz del proyecto:
# source("scripts/etl_kobo_processed.R")

# -------------------------------------------------------------------------
# 0. Paquetes y configuracion
# -------------------------------------------------------------------------

if (file.exists(".Renviron")) {
  readRenviron(".Renviron")
}

required_packages <- c(
  "httr",
  "jsonlite",
  "janitor",
  "lubridate",
  "readr",
  "readxl",
  "dplyr"
)

missing_packages <- required_packages[!vapply(
  required_packages,
  requireNamespace,
  quietly = TRUE,
  FUN.VALUE = logical(1)
)]

if (length(missing_packages) > 0) {
  stop(
    "Faltan paquetes. Instala con: install.packages(c(",
    paste(sprintf('\"%s\"', missing_packages), collapse = ", "),
    "))",
    call. = FALSE
  )
}

env_first <- function(names, default = "") {
  for (name in names) {
    value <- Sys.getenv(name, unset = NA_character_)

    if (!is.na(value) && nzchar(trimws(value))) {
      return(trimws(value))
    }
  }

  default
}

kobo_token <- env_first(c("KOBO_TOKEN", "KOBO_API_TOKEN"))
kobo_form_uid <- env_first(c("KOBO_FORM_UID", "KOBO_ASSET_UID"))
kobo_api_url <- env_first(c("KOBO_API_URL", "KOBO_BASE_URL"), "https://eu.kobotoolbox.org")
kobo_page_size <- as.integer(env_first("KOBO_PAGE_SIZE", "10000"))

if (!nzchar(kobo_token) || !nzchar(kobo_form_uid)) {
  stop(
    "Falta configurar KOBO_TOKEN y KOBO_FORM_UID en .Renviron.",
    call. = FALSE
  )
}

if (is.na(kobo_page_size) || kobo_page_size < 1) {
  kobo_page_size <- 10000
}

kobo_api_url <- sub("/+$", "", kobo_api_url)
metadata_url <- paste0(kobo_api_url, "/api/v2/assets/", kobo_form_uid, "/")
data_url <- paste0(metadata_url, "data/")

message("Configuracion KoBo OK")
message("- Servidor: ", kobo_api_url)
message("- Formulario: ", kobo_form_uid)
message("- Token cargado: ", nchar(kobo_token), " caracteres")

# -------------------------------------------------------------------------
# 1. Extraccion desde KoBo
# -------------------------------------------------------------------------

kobo_get <- function(url, query = list()) {
  response <- httr::RETRY(
    verb = "GET",
    url = url,
    httr::add_headers(
      Authorization = paste("Token", kobo_token),
      Accept = "application/json"
    ),
    query = query,
    times = 3,
    pause_min = 1,
    pause_cap = 5,
    terminate_on = c(400, 401, 403, 404),
    httr::timeout(90)
  )
  
  status <- httr::status_code(response)
  
  if (status >= 400) {
    detail <- switch(
      as.character(status),
      "401" = "token ausente o invalido",
      "403" = "sin permisos para este formulario",
      "404" = "formulario no encontrado o sin acceso",
      "429" = "limite de uso de la API",
      "error de consulta a KoBo"
    )
    
    stop(
      "Error KoBo HTTP ", status, ": ", detail,
      "\nURL: ", url,
      call. = FALSE
    )
  }
  
  jsonlite::fromJSON(
    httr::content(response, as = "text", encoding = "UTF-8"),
    simplifyVector = FALSE
  )
}

metadata <- kobo_get(metadata_url)

if (!is.null(metadata$data) && nzchar(metadata$data)) {
  data_url <- metadata$data
}

message("Conexion OK")
message("- Nombre formulario: ", metadata$name)
message("- Envios reportados: ", metadata$deployment__submission_count)
message("- Endpoint datos: ", data_url)

# -------------------------------------------------------------------------
# 1.1 Extraccion paginada desde KoBo
# -------------------------------------------------------------------------

all_results <- list()
extract_log <- data.frame()

limit <- min(kobo_page_size, 10000)
start <- 0
page <- 1
total_esperado <- NA_integer_

data_url_actual <- data_url

message("Endpoint usado para descarga: ", data_url_actual)
message("Tamano de pagina usado: ", limit)

repeat {
  
  query <- list(
    format = "json",
    limit = limit,
    start = start
  )
  
  message("Descargando pagina ", page, " | start = ", start)
  
  payload <- kobo_get(data_url_actual, query = query)
  
  if (page == 1 && !is.null(payload$count)) {
    total_esperado <- as.integer(payload$count)
    message("Total esperado segun Kobo: ", total_esperado)
  }
  
  results <- payload$results
  
  rows_page <- if (is.null(results)) {
    0
  } else {
    length(results)
  }
  
  message("Registros en esta pagina: ", rows_page)
  
  if (rows_page > 0) {
    all_results <- c(all_results, results)
  }
  
  total_descargado <- length(all_results)
  
  has_next <- !is.null(payload[["next"]]) &&
    !is.na(payload[["next"]]) &&
    nzchar(payload[["next"]])
  
  extract_log <- rbind(
    extract_log,
    data.frame(
      page = page,
      start = start,
      limit = limit,
      rows = rows_page,
      total_descargado = total_descargado,
      total_esperado = total_esperado,
      has_next = has_next,
      stringsAsFactors = FALSE
    )
  )
  
  message("Total descargado acumulado: ", total_descargado)
  
  if (!is.na(total_esperado) && total_descargado >= total_esperado) {
    message("Descarga completa segun count de Kobo.")
    break
  }
  
  if (rows_page == 0) {
    message("Pagina vacia. Se detiene la descarga.")
    break
  }
  
  start <- start + rows_page
  page <- page + 1
  
  if (page > 100000) {
    stop("Se detuvo la descarga por proteccion anti-loop. Revisa paginacion.", call. = FALSE)
  }
}

base_raw <- if (length(all_results) == 0) {
  data.frame()
} else {
  jsonlite::fromJSON(
    jsonlite::toJSON(all_results, auto_unbox = TRUE, null = "null"),
    flatten = TRUE
  )
}

message("Extraccion completa")
message("- Filas descargadas raw: ", nrow(base_raw))
message("- Columnas descargadas raw: ", ncol(base_raw))

if (!is.na(total_esperado) && nrow(base_raw) < total_esperado) {
  warning(
    "Descarga posiblemente incompleta: Kobo reporta ",
    total_esperado,
    " registros, pero se descargaron ",
    nrow(base_raw),
    ". Revisa extract_log."
  )
}

print(extract_log)
# -------------------------------------------------------------------------
# 2. Funciones de limpieza
# -------------------------------------------------------------------------

empty_to_na <- function(x) {
  if (!is.character(x)) {
    return(x)
  }

  x <- trimws(x)
  x[x %in% c("", "NA", "N/A", "na", "n/a", "NULL", "null", "None", "none")] <- NA_character_
  x
}

as_numeric_safe <- function(x) {
  if (is.numeric(x)) {
    return(x)
  }

  x <- as.character(x)
  x <- trimws(x)
  x[x == ""] <- NA_character_
  x <- gsub(",", ".", x, fixed = TRUE)

  suppressWarnings(as.numeric(x))
}

as_date_safe <- function(x) {
  if (inherits(x, "Date")) {
    return(x)
  }

  x <- empty_to_na(as.character(x))
  parsed <- suppressWarnings(lubridate::ymd(x, quiet = TRUE))

  if (all(is.na(parsed))) {
    parsed <- suppressWarnings(as.Date(x))
  }

  parsed
}

as_datetime_safe <- function(x) {
  if (inherits(x, "POSIXct")) {
    return(x)
  }

  x <- empty_to_na(as.character(x))
  parsed <- suppressWarnings(lubridate::ymd_hms(x, tz = "UTC", quiet = TRUE))

  if (all(is.na(parsed))) {
    parsed <- suppressWarnings(lubridate::ymd_hm(x, tz = "UTC", quiet = TRUE))
  }

  if (all(is.na(parsed))) {
    parsed <- suppressWarnings(as.POSIXct(x, tz = "UTC"))
  }

  parsed
}

coalesce_text <- function(df, columns) {
  existing <- intersect(columns, names(df))

  if (length(existing) == 0) {
    return(rep(NA_character_, nrow(df)))
  }

  values <- lapply(df[existing], as.character)
  dplyr::coalesce(!!!values)
}

coalesce_value <- function(df, columns) {
  existing <- intersect(columns, names(df))

  if (length(existing) == 0) {
    return(rep(NA, nrow(df)))
  }

  dplyr::coalesce(!!!df[existing])
}

row_sum_or_na <- function(df, columns) {
  columns <- intersect(columns, names(df))

  if (length(columns) == 0) {
    return(rep(NA_real_, nrow(df)))
  }

  values <- df[columns]
  all_missing <- apply(is.na(values), 1, all)
  total <- rowSums(values, na.rm = TRUE)
  total[all_missing] <- NA_real_
  total
}

extract_geo <- function(raw_geo, position, n_rows) {
  if (is.null(raw_geo)) {
    return(rep(NA_real_, n_rows))
  }

  if (is.data.frame(raw_geo) || is.matrix(raw_geo)) {
    if (ncol(raw_geo) < position) {
      return(rep(NA_real_, nrow(raw_geo)))
    }

    return(suppressWarnings(as.numeric(raw_geo[, position])))
  }

  vapply(
    raw_geo,
    function(value) {
      if (is.null(value) || length(value) < position) {
        return(NA_real_)
      }

      suppressWarnings(as.numeric(value[[position]]))
    },
    FUN.VALUE = numeric(1)
  )
}

list_columns_to_json <- function(df) {
  list_columns <- names(df)[vapply(df, is.list, FUN.VALUE = logical(1))]

  for (column in list_columns) {
    df[[column]] <- vapply(
      df[[column]],
      function(value) {
        if (is.null(value) || length(value) == 0) {
          return(NA_character_)
        }

        jsonlite::toJSON(value, auto_unbox = TRUE, null = "null")
      },
      FUN.VALUE = character(1)
    )
  }

  df
}

# -------------------------------------------------------------------------
# 3. Limpieza base
# -------------------------------------------------------------------------

base_clean <- jsonlite::flatten(base_raw, recursive = TRUE)

dictionary <- data.frame(
  original_column = names(base_clean),
  clean_column = janitor::make_clean_names(names(base_clean)),
  stringsAsFactors = FALSE
)

names(base_clean) <- dictionary$clean_column

character_columns <- names(base_clean)[vapply(base_clean, is.character, FUN.VALUE = logical(1))]

for (column in character_columns) {
  base_clean[[column]] <- empty_to_na(base_clean[[column]])
}

datetime_columns <- intersect(c("start", "end", "submission_time"), names(base_clean))
date_columns <- grep("(^fecha|fecha_|_fecha|fecha$)", names(base_clean), value = TRUE)
date_columns <- setdiff(date_columns, datetime_columns)

for (column in datetime_columns) {
  base_clean[[column]] <- as_datetime_safe(base_clean[[column]])
}

for (column in date_columns) {
  converted <- as_date_safe(base_clean[[column]])

  if (sum(!is.na(converted)) > 0) {
    base_clean[[column]] <- converted
  }
}

beneficiary_columns <- intersect(
  c(
    "actividades_ben_hombres",
    "actividades_ben_mujeres",
    "actividades_ben_ninos",
    "actividades_ben_ninas",
    "actividades_ben_pcd",
    "actividades_ben_desplazado_afectado_violencia",
    "actividades_ben_persona_acogida",
    "actividades_ben_otro_contexto"
  ),
  names(base_clean)
)

for (column in beneficiary_columns) {
  base_clean[[column]] <- as_numeric_safe(base_clean[[column]])
}

base_clean$total_beneficiarios <- row_sum_or_na(base_clean, beneficiary_columns)

if ("_geolocation" %in% names(base_raw)) {
  base_clean$latitud <- extract_geo(base_raw[["_geolocation"]], 1, nrow(base_raw))
  base_clean$longitud <- extract_geo(base_raw[["_geolocation"]], 2, nrow(base_raw))
}

# -------------------------------------------------------------------------
# 4. Etiquetas desde XLSForm, si existe
# -------------------------------------------------------------------------

find_xlsform <- function() {
  candidates <- list.files(
    "trabajo",
    pattern = "formulario.*\\.xlsx$",
    full.names = TRUE,
    ignore.case = TRUE
  )

  if (length(candidates) == 0) {
    return(NA_character_)
  }

  candidates[1]
}

pick_label_column <- function(df) {
  candidates <- c("label_espanol", "label", "label_es", "label_en", "label_english")
  found <- intersect(candidates, names(df))

  if (length(found) > 0) {
    return(found[1])
  }

  fallback <- setdiff(names(df), c("list_name", "name"))

  if (length(fallback) == 0) {
    return(NA_character_)
  }

  fallback[1]
}

build_survey_fields <- function(survey) {
  group_stack <- character()
  fields <- list()

  for (i in seq_len(nrow(survey))) {
    type <- tolower(trimws(as.character(survey$type[i])))
    name <- trimws(as.character(survey$name[i]))

    if (!nzchar(type) || is.na(type)) {
      next
    }

    if (grepl("^begin[_ ]group|^begin[_ ]repeat", type)) {
      if (nzchar(name) && !is.na(name)) {
        group_stack <- c(group_stack, name)
      }
      next
    }

    if (grepl("^end[_ ]group|^end[_ ]repeat", type)) {
      if (length(group_stack) > 0) {
        group_stack <- group_stack[-length(group_stack)]
      }
      next
    }

    if (!nzchar(name) || is.na(name)) {
      next
    }

    full_name <- paste(c(group_stack, name), collapse = "/")
    type_parts <- unlist(strsplit(type, "\\s+"))

    fields[[length(fields) + 1]] <- data.frame(
      full_name = full_name,
      clean_name = janitor::make_clean_names(full_name),
      type = type,
      choice_list = if (length(type_parts) >= 2) type_parts[2] else NA_character_,
      stringsAsFactors = FALSE
    )
  }

  if (length(fields) == 0) {
    return(data.frame())
  }

  dplyr::bind_rows(fields)
}

apply_xlsform_labels <- function(df, dictionary) {
  xlsform_path <- find_xlsform()

  if (is.na(xlsform_path) || !file.exists(xlsform_path)) {
    message("No se encontro XLSForm en trabajo/. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary))
  }

  sheets <- readxl::excel_sheets(xlsform_path)
  sheet_names <- tolower(sheets)

  if (!"survey" %in% sheet_names || !"choices" %in% sheet_names) {
    message("El XLSForm no tiene hojas survey/choices. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary))
  }

  message("Aplicando etiquetas desde XLSForm: ", xlsform_path)

  survey <- readxl::read_excel(xlsform_path, sheet = sheets[which(sheet_names == "survey")[1]])
  choices <- readxl::read_excel(xlsform_path, sheet = sheets[which(sheet_names == "choices")[1]])

  names(survey) <- janitor::make_clean_names(names(survey))
  names(choices) <- janitor::make_clean_names(names(choices))

  if (!all(c("type", "name") %in% names(survey)) ||
      !all(c("list_name", "name") %in% names(choices))) {
    message("El XLSForm no tiene columnas minimas. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary))
  }

  label_col <- pick_label_column(choices)

  if (is.na(label_col) || !label_col %in% names(choices)) {
    message("No se encontro columna de etiquetas en choices. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary))
  }

  choices$list_name <- as.character(choices$list_name)
  choices$name <- as.character(choices$name)
  choices$label_value <- as.character(choices[[label_col]])

  survey$type <- as.character(survey$type)
  survey$name <- as.character(survey$name)
  fields <- build_survey_fields(survey)

  if (nrow(fields) == 0 || !all(c("type", "clean_name", "choice_list") %in% names(fields))) {
    message("No se encontraron campos mapeables en survey. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary))
  }

  select_fields <- fields[
    grepl("^select_one|^select_multiple", fields$type) &
      fields$clean_name %in% names(df) &
      !is.na(fields$choice_list),
  ]

  if (nrow(select_fields) > 0) {
    for (i in seq_len(nrow(select_fields))) {
      field <- select_fields[i, ]
      choices_i <- choices[choices$list_name == field$choice_list, ]

      if (nrow(choices_i) == 0) {
        next
      }

      code_to_label <- stats::setNames(choices_i$label_value, choices_i$name)
      values <- as.character(df[[field$clean_name]])

      if (startsWith(field$type, "select_one")) {
        label_name <- paste0(field$clean_name, "_label")
        df[[label_name]] <- unname(code_to_label[values])
        df[[label_name]][is.na(values) | !nzchar(values)] <- NA_character_
      }

      if (startsWith(field$type, "select_multiple")) {
        label_name <- paste0(field$clean_name, "_labels")
        df[[label_name]] <- vapply(
          values,
          function(value) {
            if (is.na(value) || !nzchar(value)) {
              return(NA_character_)
            }

            codes <- unlist(strsplit(value, "\\s+"))
            labels <- unname(code_to_label[codes])
            labels <- labels[!is.na(labels)]

            if (length(labels) == 0) {
              return(NA_character_)
            }

            paste(labels, collapse = "; ")
          },
          FUN.VALUE = character(1)
        )
      }
    }
  }

  fields_dictionary <- dplyr::select(
    fields,
    clean_column = clean_name,
    question_type = type,
    choice_list
  )

  dictionary <- dplyr::left_join(dictionary, fields_dictionary, by = "clean_column")

  list(data = df, dictionary = dictionary)
}

labelled <- apply_xlsform_labels(base_clean, dictionary)
base_clean <- labelled$data
dictionary <- labelled$dictionary

# -------------------------------------------------------------------------
# 5. Creacion de base procesada
# -------------------------------------------------------------------------

base_processed <- dplyr::mutate(
  base_clean,
  registro_id = coalesce_text(base_clean, c("uuid", "id")),
  fecha_actividad = coalesce_value(base_clean, c("metadata_fecha_actividad", "fecha_reporte")),
  fecha_envio = as.Date(coalesce_value(base_clean, c("submission_time", "end", "start"))),
  anio_actividad = lubridate::year(fecha_actividad),
  mes_actividad = lubridate::month(fecha_actividad),
  departamento = coalesce_text(base_clean, c("metadata_departamento_label", "metadata_departamento")),
  municipio = coalesce_text(base_clean, c("metadata_municipio_label", "metadata_municipio")),
  linea = coalesce_text(base_clean, c("actividades_linea_label", "actividades_linea")),
  tematica = coalesce_text(base_clean, c("actividades_tematica_label", "actividades_tematica")),
  tipo_reporte = coalesce_text(base_clean, c("metadata_tipo_reporte_label", "metadata_tipo_reporte")),
  tipo_actividad = coalesce_text(
    base_clean,
    c("actividades_tipo_actividad_reportar_label", "actividades_tipo_actividad_reportar")
  ),
  actividad = coalesce_text(base_clean, c("actividades_actividad_label", "actividades_actividad")),
  estado_actividad = coalesce_text(
    base_clean,
    c("actividades_estado_actividad_label", "actividades_estado_actividad")
  ),
  tipo_atencion = coalesce_text(base_clean, c("actividades_tipo_atencion_label", "actividades_tipo_atencion")),
  impacto = coalesce_text(base_clean, c("actividades_impacto_reportar_labels", "actividades_impacto_reportar")),
  qa_sin_fecha_actividad = is.na(fecha_actividad),
  qa_sin_departamento = is.na(departamento),
  qa_sin_municipio = is.na(municipio),
  qa_sin_total_beneficiarios = is.na(total_beneficiarios)
)

if ("registro_id" %in% names(base_processed)) {
  base_processed <- dplyr::arrange(base_processed, dplyr::desc(fecha_envio))
  base_processed <- dplyr::distinct(base_processed, registro_id, .keep_all = TRUE)
}

quality_summary <- data.frame(
  indicador = c(
    "filas_descargadas",
    "paginas_descargadas",
    "filas_procesadas",
    "columnas_procesadas",
    "sin_fecha_actividad",
    "sin_departamento",
    "sin_municipio",
    "sin_total_beneficiarios"
  ),
  valor = c(
    nrow(base_raw),
    nrow(extract_log),
    nrow(base_processed),
    ncol(base_processed),
    sum(base_processed$qa_sin_fecha_actividad, na.rm = TRUE),
    sum(base_processed$qa_sin_departamento, na.rm = TRUE),
    sum(base_processed$qa_sin_municipio, na.rm = TRUE),
    sum(base_processed$qa_sin_total_beneficiarios, na.rm = TRUE)
  )
)

# -------------------------------------------------------------------------
# 6. Guardar processed
# -------------------------------------------------------------------------

dir.create("data/processed", recursive = TRUE, showWarnings = FALSE)

processed_rds_path <- file.path("data/processed", "base_kobo_processed.rds")
processed_csv_path <- file.path("data/processed", "base_kobo_processed.csv")
dictionary_csv_path <- file.path("data/processed", "diccionario_kobo.csv")
quality_csv_path <- file.path("data/processed", "resumen_calidad_kobo.csv")

saveRDS(base_processed, processed_rds_path)
readr::write_csv(list_columns_to_json(base_processed), processed_csv_path, na = "")
readr::write_csv(dictionary, dictionary_csv_path, na = "")
readr::write_csv(quality_summary, quality_csv_path, na = "")

message("Base processed creada")
message("- Filas processed: ", nrow(base_processed))
message("- Columnas processed: ", ncol(base_processed))
message("- Archivo RDS: ", processed_rds_path)
message("- Archivo CSV: ", processed_csv_path)
message("- Diccionario: ", dictionary_csv_path)
message("- Calidad: ", quality_csv_path)

