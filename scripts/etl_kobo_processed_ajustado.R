#!/usr/bin/env Rscript
# Proyecto OCHA - ETL unico hasta base procesada
# Version ajustada: descarga completa, limpieza de nombres/textos,
# seleccion de variables basada en XLSForm y salida curada.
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
    paste(sprintf('"%s"', missing_packages), collapse = ", "),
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

# En el endpoint /api/v2/assets/{uid}/data/ usar paginas pequenas y estables.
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
    message("Total esperado segun KoBo: ", total_esperado)
  }

  results <- payload$results
  rows_page <- if (is.null(results)) 0 else length(results)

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

  message("Registros pagina: ", rows_page)
  message("Total descargado acumulado: ", total_descargado)

  if (!is.na(total_esperado) && total_descargado >= total_esperado) {
    message("Descarga completa segun count de KoBo.")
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
    "Descarga posiblemente incompleta: KoBo reporta ",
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

normalize_text_encoding <- function(x) {
  if (!is.character(x)) {
    return(x)
  }

  x <- iconv(x, from = "", to = "UTF-8", sub = "")
  x <- utils::URLdecode(x)

  # Corrige mojibake frecuente: PoblaciÃ³n -> Población, SeÃ±al -> Señal
  suspect <- grepl("Ã|Â|â", x)
  if (any(suspect, na.rm = TRUE)) {
    fixed <- suppressWarnings(iconv(x[suspect], from = "latin1", to = "UTF-8"))
    x[suspect] <- ifelse(!is.na(fixed), fixed, x[suspect])
  }

  x <- gsub("\\u00A0", " ", x, fixed = TRUE)
  x <- gsub("[\r\n\t]+", " ", x)
  x <- gsub("[[:cntrl:]]+", " ", x)
  x <- gsub("\\s+", " ", x)
  trimws(x)
}

clean_bad_chars <- function(x) {
  if (!is.character(x)) {
    return(x)
  }
  
  vapply(
    x,
    function(value) {
      if (is.na(value)) {
        return(NA_character_)
      }
      
      value <- enc2utf8(value)
      
      value <- tryCatch(
        {
          raw_value <- charToRaw(value)
          
          # Eliminar NUL byte y caracteres de control invisibles
          raw_value <- raw_value[
            !(as.integer(raw_value) %in% c(0:8, 11, 12, 14:31, 127))
          ]
          
          out <- rawToChar(raw_value)
          
          # Asegurar UTF-8 valido
          out <- iconv(out, from = "UTF-8", to = "UTF-8", sub = "")
          
          # Limpiar saltos de linea excesivos y espacios raros
          out <- gsub("[\r\n\t]+", " ", out)
          out <- gsub("\\s+", " ", out)
          trimws(out)
        },
        error = function(e) {
          # Si algo sigue fallando, devuelve NA para no romper todo el ETL
          NA_character_
        }
      )
      
      value
    },
    FUN.VALUE = character(1),
    USE.NAMES = FALSE
  )
}

empty_to_na <- function(x) {
  if (!is.character(x)) {
    return(x)
  }
  
  x <- clean_bad_chars(x)
  
  x <- trimws(x)
  
  x[x %in% c(
    "",
    "NA", "N/A",
    "na", "n/a",
    "NULL", "null",
    "None", "none"
  )] <- NA_character_
  
  x
}

as_numeric_safe <- function(x) {
  if (is.numeric(x)) {
    return(x)
  }

  x <- empty_to_na(as.character(x))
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
    parsed <- suppressWarnings(lubridate::dmy(x, quiet = TRUE))
  }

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

  values <- lapply(df[existing], function(x) empty_to_na(as.character(x)))
  dplyr::coalesce(!!!values)
}

coalesce_value <- function(df, columns) {
  existing <- intersect(columns, names(df))

  if (length(existing) == 0) {
    return(rep(NA, nrow(df)))
  }

  dplyr::coalesce(!!!df[existing])
}

select_label_or_code <- function(df, column) {
  coalesce_text(
    df,
    c(
      paste0(column, "_label"),
      paste0(column, "_labels"),
      column
    )
  )
}

row_sum_or_na <- function(df, columns) {
  columns <- intersect(columns, names(df))

  if (length(columns) == 0) {
    return(rep(NA_real_, nrow(df)))
  }

  values <- df[columns]
  values[] <- lapply(values, as_numeric_safe)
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

  if (is.character(raw_geo)) {
    return(vapply(
      raw_geo,
      function(value) {
        if (is.na(value) || !nzchar(value)) {
          return(NA_real_)
        }

        parsed <- tryCatch(jsonlite::fromJSON(value), error = function(e) NULL)

        if (!is.null(parsed) && length(parsed) >= position) {
          return(suppressWarnings(as.numeric(parsed[[position]])))
        }

        value <- gsub("\\[|\\]", "", value)
        parts <- unlist(strsplit(value, "[,; ]+"))
        parts <- parts[nzchar(parts)]

        if (length(parts) < position) {
          return(NA_real_)
        }

        suppressWarnings(as.numeric(parts[[position]]))
      },
      FUN.VALUE = numeric(1)
    ))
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
base_clean <- list_columns_to_json(base_clean)

original_columns <- names(base_clean)
clean_columns <- janitor::make_clean_names(original_columns)
clean_columns <- make.unique(clean_columns, sep = "_")

dictionary <- data.frame(
  original_column = original_columns,
  clean_column = clean_columns,
  stringsAsFactors = FALSE
)

names(base_clean) <- clean_columns

character_columns <- names(base_clean)[vapply(base_clean, is.character, FUN.VALUE = logical(1))]

for (column in character_columns) {
  base_clean[[column]] <- empty_to_na(base_clean[[column]])
}

# Extraer geolocalizacion antes de descartar campos tecnicos
geo_candidates <- intersect(c("geolocation", "_geolocation"), names(base_clean))
if (length(geo_candidates) > 0) {
  base_clean$latitud <- extract_geo(base_clean[[geo_candidates[1]]], 1, nrow(base_clean))
  base_clean$longitud <- extract_geo(base_clean[[geo_candidates[1]]], 2, nrow(base_clean))
}

# -------------------------------------------------------------------------
# 4. Etiquetas y estructura desde XLSForm
# -------------------------------------------------------------------------

find_xlsform <- function() {
  preferred <- c(
    file.path("trabajo", "formulario_monitoreo_OCHA_ajustado_brotes.xlsx"),
    "formulario_monitoreo_OCHA_ajustado_brotes.xlsx",
    file.path("data", "raw", "formulario_monitoreo_OCHA_ajustado_brotes.xlsx")
  )

  preferred <- preferred[file.exists(preferred)]

  if (length(preferred) > 0) {
    return(preferred[1])
  }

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
  repeat_stack <- logical()
  fields <- list()

  for (i in seq_len(nrow(survey))) {
    type <- tolower(trimws(as.character(survey$type[i])))
    name <- trimws(as.character(survey$name[i]))

    if (!nzchar(type) || is.na(type)) {
      next
    }

    if (grepl("^begin[_ ]group|^begin[_ ]repeat", type)) {
      is_repeat <- grepl("^begin[_ ]repeat", type) || any(repeat_stack)

      if (nzchar(name) && !is.na(name)) {
        group_stack <- c(group_stack, name)
        repeat_stack <- c(repeat_stack, is_repeat)
      }
      next
    }

    if (grepl("^end[_ ]group|^end[_ ]repeat", type)) {
      if (length(group_stack) > 0) {
        group_stack <- group_stack[-length(group_stack)]
        repeat_stack <- repeat_stack[-length(repeat_stack)]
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
      is_note = grepl("^note$", type),
      is_repeat = any(repeat_stack),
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
    message("No se encontro XLSForm. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary, fields = data.frame()))
  }

  sheets <- readxl::excel_sheets(xlsform_path)
  sheet_names <- tolower(sheets)

  if (!"survey" %in% sheet_names || !"choices" %in% sheet_names) {
    message("El XLSForm no tiene hojas survey/choices. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary, fields = data.frame()))
  }

  message("Aplicando estructura y etiquetas desde XLSForm: ", xlsform_path)

  survey <- readxl::read_excel(xlsform_path, sheet = sheets[which(sheet_names == "survey")[1]])
  choices <- readxl::read_excel(xlsform_path, sheet = sheets[which(sheet_names == "choices")[1]])

  names(survey) <- janitor::make_clean_names(names(survey))
  names(choices) <- janitor::make_clean_names(names(choices))

  if (!all(c("type", "name") %in% names(survey)) ||
      !all(c("list_name", "name") %in% names(choices))) {
    message("El XLSForm no tiene columnas minimas. Se conservan codigos KoBo.")
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary, fields = data.frame()))
  }

  label_col <- pick_label_column(choices)

  choices$list_name <- as.character(choices$list_name)
  choices$name <- as.character(choices$name)
  choices$label_value <- if (!is.na(label_col) && label_col %in% names(choices)) {
    empty_to_na(as.character(choices[[label_col]]))
  } else {
    as.character(choices$name)
  }

  survey$type <- as.character(survey$type)
  survey$name <- as.character(survey$name)
  fields <- build_survey_fields(survey)

  if (nrow(fields) == 0) {
    dictionary$question_type <- NA_character_
    dictionary$choice_list <- NA_character_
    return(list(data = df, dictionary = dictionary, fields = fields))
  }

  # Garantiza que existan las columnas del formulario aunque aun no tengan registros.
  expected_main <- fields$clean_name[!fields$is_note & !fields$is_repeat]
  missing_expected <- setdiff(expected_main, names(df))

  if (length(missing_expected) > 0) {
    for (column in missing_expected) {
      df[[column]] <- NA
    }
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
    choice_list,
    is_note,
    is_repeat
  )

  dictionary <- dplyr::left_join(dictionary, fields_dictionary, by = "clean_column")

  list(data = df, dictionary = dictionary, fields = fields)
}

labelled <- apply_xlsform_labels(base_clean, dictionary)
base_clean <- labelled$data
dictionary <- labelled$dictionary
survey_fields <- labelled$fields

character_columns <- names(base_clean)[vapply(base_clean, is.character, FUN.VALUE = logical(1))]
for (column in character_columns) {
  base_clean[[column]] <- empty_to_na(base_clean[[column]])
}

# -------------------------------------------------------------------------
# 5. Creacion de base procesada curada
# -------------------------------------------------------------------------

activity_beneficiary_columns <- c(
  "actividades_ben_hombres",
  "actividades_ben_mujeres",
  "actividades_ben_ninos",
  "actividades_ben_ninas",
  "actividades_ben_pcd",
  "actividades_ben_desplazado_afectado_violencia",
  "actividades_ben_persona_acogida",
  "actividades_ben_otro_contexto"
)

brote_beneficiary_columns <- c(
  "situacion_detalle_brote_brote_total_hombres_mayores18",
  "situacion_detalle_brote_brote_total_mujeres_mayores18",
  "situacion_detalle_brote_brote_total_ninos_menores18",
  "situacion_detalle_brote_brote_total_ninas_menores18",
  "situacion_detalle_brote_brote_pcd",
  "situacion_detalle_brote_brote_desplazadas_afectadas_violencia",
  "situacion_detalle_brote_brote_personas_acogida",
  "situacion_detalle_brote_brote_otro_contexto"
)

numeric_columns <- intersect(
  c(
    activity_beneficiary_columns,
    brote_beneficiary_columns,
    "actividades_kits_entregados",
    "actividades_cantidad_instituciones",
    "situacion_pob_afectada",
    "situacion_detalle_brote_brote_poblacion_afectada",
    "situacion_detalle_brote_brote_semana",
    "situacion_detalle_brote_brote_numero_enfermos",
    "situacion_detalle_brote_brote_numero_expuestos",
    "situacion_detalle_brote_brote_tasa_ataque",
    "situacion_detalle_brote_brote_num_fallecidos",
    "situacion_detalle_brote_brote_numero_contacto",
    "situacion_detalle_brote_brote_positivos"
  ),
  names(base_clean)
)

for (column in numeric_columns) {
  base_clean[[column]] <- as_numeric_safe(base_clean[[column]])
}

date_columns <- intersect(
  c(
    "fecha_reporte",
    "metadata_fecha_actividad",
    "actividades_fecha_recepcion",
    "situacion_detalle_brote_brote_fecha_ocurrencia",
    "situacion_detalle_brote_brote_fecha_deteccion",
    "situacion_detalle_brote_brote_fecha_notificacion",
    "situacion_detalle_brote_brote_fecha_iec_intervencion",
    "situacion_detalle_brote_brote_fecha_toma_muestras",
    "situacion_detalle_brote_brote_fecha_envio_lspd",
    "situacion_detalle_brote_brote_fecha_resultado_lab"
  ),
  names(base_clean)
)

for (column in date_columns) {
  base_clean[[column]] <- as_date_safe(base_clean[[column]])
}

for (column in intersect(c("start", "end", "submission_time"), names(base_clean))) {
  base_clean[[column]] <- as_datetime_safe(base_clean[[column]])
}

base_clean$total_beneficiarios <- row_sum_or_na(base_clean, activity_beneficiary_columns)
base_clean$total_beneficiarios_brote <- row_sum_or_na(base_clean, brote_beneficiary_columns)

base_processed <- dplyr::mutate(
  base_clean,
  registro_id = coalesce_text(base_clean, c("uuid", "id", "meta_instance_id")),
  fecha_actividad = as_date_safe(coalesce_value(base_clean, c("metadata_fecha_actividad", "fecha_reporte"))),
  fecha_envio = as.Date(coalesce_value(base_clean, c("submission_time", "end", "start"))),
  anio_actividad = lubridate::year(fecha_actividad),
  mes_actividad = lubridate::month(fecha_actividad),

  linea = select_label_or_code(base_clean, "metadata_linea"),
  responsable = select_label_or_code(base_clean, "metadata_responsable"),
  responsable_otro_nombre = coalesce_text(base_clean, c("metadata_responsable_otro_nombre")),
  departamento = select_label_or_code(base_clean, "metadata_departamento"),
  municipio = select_label_or_code(base_clean, "metadata_municipio"),
  tipo_reporte = select_label_or_code(base_clean, "metadata_tipo_reporte"),

  tematica = select_label_or_code(base_clean, "actividades_tematica"),
  tipo_actividad = select_label_or_code(base_clean, "actividades_tipo_actividad_reportar"),
  actividad = select_label_or_code(base_clean, "actividades_actividad"),
  estado_actividad = select_label_or_code(base_clean, "actividades_estado_actividad"),
  tipo_atencion = select_label_or_code(base_clean, "actividades_tipo_atencion"),
  tipo_compra = select_label_or_code(base_clean, "actividades_tipo_compra"),
  seguimiento_compras = select_label_or_code(base_clean, "actividades_seguimiento_compras"),
  impacto = select_label_or_code(base_clean, "actividades_impacto_reportar"),
  detalle_instituciones_json = coalesce_text(base_clean, c("actividades_detalle_instituciones")),

  situacion_tipo = select_label_or_code(base_clean, "situacion_tipo_situacion"),
  situacion_afecta_servicios_salud = select_label_or_code(base_clean, "situacion_afecta_servicios_salud"),
  situacion_afecta_acceso_servicios_salud = select_label_or_code(base_clean, "situacion_afecta_acceso_servicios_salud"),
  situacion_afecta_ocupacion_hospitalaria = select_label_or_code(base_clean, "situacion_afecta_ocupacion_hospitalaria"),
  situacion_afecta_entrega_medicamentos = select_label_or_code(base_clean, "situacion_afecta_entrega_medicamentos"),
  situacion_riesgo_gobernanza_salud = select_label_or_code(base_clean, "situacion_riesgo_gobernanza_salud"),
  situacion_zona = select_label_or_code(base_clean, "situacion_zona"),
  situacion_severidad = select_label_or_code(base_clean, "situacion_severidad"),
  situacion_tiene_dato_pob_afectada = select_label_or_code(base_clean, "situacion_tiene_dato_pob_afectada"),
  situacion_impacto_operativo = select_label_or_code(base_clean, "situacion_impacto_operativo"),
  situacion_necesidades = select_label_or_code(base_clean, "situacion_necesidades"),

  brote_toman_muestras = select_label_or_code(base_clean, "situacion_detalle_brote_brote_toman_muestras"),

  qa_sin_fecha_actividad = is.na(fecha_actividad),
  qa_sin_departamento = is.na(departamento),
  qa_sin_municipio = is.na(municipio),
  qa_sin_total_beneficiarios = is.na(total_beneficiarios)
)

if ("registro_id" %in% names(base_processed)) {
  base_processed <- dplyr::arrange(base_processed, dplyr::desc(fecha_envio))
  base_processed <- dplyr::distinct(base_processed, registro_id, .keep_all = TRUE)
}

# Variables finales: aliases analiticos + variables reales del formulario vigente.
base_columns <- c(
  "registro_id",
  "id",
  "uuid",
  "formhub_uuid",
  "fecha_reporte",
  "fecha_actividad",
  "fecha_envio",
  "anio_actividad",
  "mes_actividad",
  "start",
  "end",
  "linea",
  "responsable",
  "responsable_otro_nombre",
  "departamento",
  "municipio",
  "tipo_reporte",
  "latitud",
  "longitud"
)

activity_columns <- c(
  "tematica",
  "tipo_actividad",
  "actividad",
  "estado_actividad",
  "tipo_atencion",
  "tipo_compra",
  "actividades_institucion_recibe",
  "actividades_nombre_encargado_recibe",
  "actividades_cargo_encargado_recibe",
  "actividades_fecha_recepcion",
  "seguimiento_compras",
  "impacto",
  activity_beneficiary_columns,
  "total_beneficiarios",
  "actividades_kits_entregados",
  "actividades_cantidad_instituciones",
  "detalle_instituciones_json"
)

situation_columns <- c(
  "situacion_tipo",
  "situacion_tipo_situacion_otra",
  "situacion_afecta_servicios_salud",
  "situacion_afecta_acceso_servicios_salud",
  "situacion_afecta_ocupacion_hospitalaria",
  "situacion_afecta_entrega_medicamentos",
  "situacion_riesgo_gobernanza_salud",
  "situacion_datos_adicionales_afectacion_servicios_salud",
  "situacion_nombre_comunidad",
  "situacion_zona",
  "situacion_severidad",
  "situacion_tiene_dato_pob_afectada",
  "situacion_pob_afectada",
  "situacion_impacto_operativo",
  "situacion_necesidades",
  "situacion_necesidades_otra",
  "situacion_descripcion_situacion"
)

brote_columns <- c(
  "situacion_detalle_brote_brote_departamento_ocurrencia",
  "situacion_detalle_brote_brote_eisp_situacion",
  "situacion_detalle_brote_brote_municipio",
  "situacion_detalle_brote_brote_localizacion",
  "situacion_detalle_brote_brote_fecha_ocurrencia",
  "situacion_detalle_brote_brote_fuente_notificacion",
  "situacion_detalle_brote_brote_poblacion_afectada",
  "situacion_detalle_brote_brote_periodo_epidemiologico",
  "situacion_detalle_brote_brote_semana",
  "situacion_detalle_brote_brote_capsula_informacion",
  "situacion_detalle_brote_brote_fecha_deteccion",
  "situacion_detalle_brote_brote_fecha_notificacion",
  "situacion_detalle_brote_brote_fecha_iec_intervencion",
  "situacion_detalle_brote_brote_fecha_toma_muestras",
  "situacion_detalle_brote_brote_fecha_envio_lspd",
  "situacion_detalle_brote_brote_fecha_resultado_lab",
  "situacion_detalle_brote_brote_numero_enfermos",
  "situacion_detalle_brote_brote_numero_expuestos",
  "situacion_detalle_brote_brote_tasa_ataque",
  "situacion_detalle_brote_brote_num_fallecidos",
  "situacion_detalle_brote_brote_numero_contacto",
  brote_beneficiary_columns,
  "total_beneficiarios_brote",
  "brote_toman_muestras",
  "situacion_detalle_brote_brote_numero_prueba",
  "situacion_detalle_brote_brote_tipo_prueba",
  "situacion_detalle_brote_brote_positivos",
  "situacion_detalle_brote_brote_agente"
)

qa_columns <- c(
  "qa_sin_fecha_actividad",
  "qa_sin_departamento",
  "qa_sin_municipio",
  "qa_sin_total_beneficiarios"
)

final_columns <- unique(c(base_columns, activity_columns, situation_columns, brote_columns, qa_columns))
missing_final <- setdiff(final_columns, names(base_processed))

if (length(missing_final) > 0) {
  for (column in missing_final) {
    base_processed[[column]] <- NA
  }
}

base_processed <- dplyr::select(base_processed, dplyr::any_of(final_columns))

# Limpieza final de texto para evitar simbolos raros en CSV.
character_columns <- names(base_processed)[vapply(base_processed, is.character, FUN.VALUE = logical(1))]
for (column in character_columns) {
  base_processed[[column]] <- empty_to_na(base_processed[[column]])
}

# Tabla secundaria para el repeat de instituciones, si existe.
instituciones_long <- data.frame()

if ("detalle_instituciones_json" %in% names(base_processed)) {
  repeat_rows <- which(!is.na(base_processed$detalle_instituciones_json) & nzchar(base_processed$detalle_instituciones_json))

  if (length(repeat_rows) > 0) {
    tmp <- list()

    for (i in repeat_rows) {
      parsed <- tryCatch(
        jsonlite::fromJSON(base_processed$detalle_instituciones_json[i], flatten = TRUE),
        error = function(e) NULL
      )

      if (!is.null(parsed) && nrow(parsed) > 0) {
        names(parsed) <- janitor::make_clean_names(names(parsed))
        parsed$registro_id <- base_processed$registro_id[i]
        parsed$fecha_actividad <- base_processed$fecha_actividad[i]
        parsed$departamento <- base_processed$departamento[i]
        parsed$municipio <- base_processed$municipio[i]
        tmp[[length(tmp) + 1]] <- parsed
      }
    }

    if (length(tmp) > 0) {
      instituciones_long <- dplyr::bind_rows(tmp)
      instituciones_long <- dplyr::relocate(instituciones_long, registro_id, fecha_actividad, departamento, municipio)
    }
  }
}

quality_summary <- data.frame(
  indicador = c(
    "filas_descargadas_raw",
    "paginas_descargadas",
    "filas_procesadas_curadas",
    "columnas_procesadas_curadas",
    "columnas_raw_originales",
    "columnas_descartadas_en_curada",
    "filas_instituciones_repeat",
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
    ncol(base_clean),
    ncol(base_clean) - ncol(base_processed),
    nrow(instituciones_long),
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

base_export <- list_columns_to_json(base_processed)

saveRDS(base_processed, processed_rds_path)

readr::write_excel_csv2(
  base_export,
  processed_csv_path,
  na = ""
)

readr::write_excel_csv2(
  dictionary,
  dictionary_csv_path,
  na = ""
)

readr::write_excel_csv2(
  quality_summary,
  quality_csv_path,
  na = ""
)

message("Base processed creada")
message("- Filas processed: ", nrow(base_processed))
message("- Columnas processed: ", ncol(base_processed))
message("- Archivo RDS: ", processed_rds_path)
message("- Archivo CSV: ", processed_csv_path)
message("- Diccionario: ", dictionary_csv_path)
message("- Calidad: ", quality_csv_path)