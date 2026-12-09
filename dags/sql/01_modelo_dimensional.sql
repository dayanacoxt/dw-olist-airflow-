-- =====================================================================
-- PROYECTO FINAL DATA WAREHOUSING
-- Script del modelo dimensional (modelo físico)
-- Dataset: Brazilian E-Commerce Public Dataset by Olist
-- Modelo: constelación de 2 tablas de hechos y 5 dimensiones
--   Hechos:      FACT_VENTAS, FACT_PAGOS
--   Dimensiones: DIM_PRODUCTO, DIM_CLIENTE, DIM_VENDEDOR,
--                DIM_TIEMPO, DIM_TIPO_PAGO
-- SQL estándar: funciona en SQL Server, PostgreSQL y MySQL.
-- Las claves *_key son claves sustitutas que asigna el proceso ETL.
-- =====================================================================

-- Borrar en orden inverso (primero hechos, luego dimensiones)
DROP TABLE IF EXISTS FACT_PAGOS;
DROP TABLE IF EXISTS FACT_VENTAS;
DROP TABLE IF EXISTS DIM_TIPO_PAGO;
DROP TABLE IF EXISTS DIM_TIEMPO;
DROP TABLE IF EXISTS DIM_VENDEDOR;
DROP TABLE IF EXISTS DIM_CLIENTE;
DROP TABLE IF EXISTS DIM_PRODUCTO;

-- ---------------------------------------------------------------------
-- DIMENSIONES
-- ---------------------------------------------------------------------

-- Fuente: olist_products + product_category_name_translation
CREATE TABLE DIM_PRODUCTO (
    producto_key        INT            NOT NULL,
    product_id_origen   VARCHAR(32)    NOT NULL,   -- clave de negocio
    categoria_pt        VARCHAR(60),
    categoria_en        VARCHAR(60),
    peso_g              INT,
    largo_cm            INT,
    alto_cm             INT,
    ancho_cm            INT,
    cantidad_fotos      INT,
    CONSTRAINT PK_DIM_PRODUCTO PRIMARY KEY (producto_key),
    CONSTRAINT UQ_DIM_PRODUCTO UNIQUE (product_id_origen)
);

-- Fuente: olist_customers + olist_geolocation (por código postal)
CREATE TABLE DIM_CLIENTE (
    cliente_key         INT            NOT NULL,
    customer_id_origen  VARCHAR(32)    NOT NULL,   -- clave de negocio
    customer_unique_id  VARCHAR(32)    NOT NULL,   -- identifica al cliente real
    codigo_postal       VARCHAR(5),
    ciudad              VARCHAR(60),
    estado              CHAR(2),
    latitud             DECIMAL(10,6),
    longitud            DECIMAL(10,6),
    CONSTRAINT PK_DIM_CLIENTE PRIMARY KEY (cliente_key),
    CONSTRAINT UQ_DIM_CLIENTE UNIQUE (customer_id_origen)
);

-- Fuente: olist_sellers + olist_geolocation (por código postal)
CREATE TABLE DIM_VENDEDOR (
    vendedor_key        INT            NOT NULL,
    seller_id_origen    VARCHAR(32)    NOT NULL,   -- clave de negocio
    codigo_postal       VARCHAR(5),
    ciudad              VARCHAR(60),
    estado              CHAR(2),
    latitud             DECIMAL(10,6),
    longitud            DECIMAL(10,6),
    CONSTRAINT PK_DIM_VENDEDOR PRIMARY KEY (vendedor_key),
    CONSTRAINT UQ_DIM_VENDEDOR UNIQUE (seller_id_origen)
);

-- Generada en el ETL a partir de order_purchase_timestamp
-- tiempo_key con formato AAAAMMDD (ej. 20170315)
CREATE TABLE DIM_TIEMPO (
    tiempo_key          INT            NOT NULL,
    fecha               DATE           NOT NULL,
    dia                 SMALLINT       NOT NULL,
    dia_semana          VARCHAR(10)    NOT NULL,
    mes                 SMALLINT       NOT NULL,
    nombre_mes          VARCHAR(10)    NOT NULL,
    trimestre           SMALLINT       NOT NULL,
    anio                SMALLINT       NOT NULL,
    fin_de_semana       SMALLINT       NOT NULL,   -- 1 = sábado/domingo, 0 = no
    CONSTRAINT PK_DIM_TIEMPO PRIMARY KEY (tiempo_key),
    CONSTRAINT UQ_DIM_TIEMPO UNIQUE (fecha)
);

-- Fuente: valores distintos de olist_order_payments.payment_type
CREATE TABLE DIM_TIPO_PAGO (
    tipo_pago_key       INT            NOT NULL,
    codigo              VARCHAR(20)    NOT NULL,   -- credit_card, boleto, ...
    descripcion         VARCHAR(40)    NOT NULL,   -- Tarjeta de crédito, ...
    grupo               VARCHAR(20)    NOT NULL,   -- Tarjeta / Efectivo / Otro
    CONSTRAINT PK_DIM_TIPO_PAGO PRIMARY KEY (tipo_pago_key),
    CONSTRAINT UQ_DIM_TIPO_PAGO UNIQUE (codigo)
);

-- ---------------------------------------------------------------------
-- TABLAS DE HECHOS
-- ---------------------------------------------------------------------

-- Grano: un ítem dentro de un pedido (fila de olist_order_items)
-- Fuente: olist_order_items + olist_orders
CREATE TABLE FACT_VENTAS (
    venta_key           INT            NOT NULL,
    producto_key        INT            NOT NULL,
    vendedor_key        INT            NOT NULL,
    cliente_key         INT            NOT NULL,
    tiempo_key          INT            NOT NULL,   -- fecha de compra
    order_id            VARCHAR(32)    NOT NULL,   -- dimensión degenerada
    order_item_id       SMALLINT       NOT NULL,   -- dimensión degenerada
    order_status        VARCHAR(15)    NOT NULL,   -- dimensión degenerada
    precio              DECIMAL(10,2)  NOT NULL,
    flete               DECIMAL(10,2)  NOT NULL,
    importe_total       DECIMAL(10,2)  NOT NULL,   -- precio + flete
    dias_entrega        INT,                       -- entrega - compra (NULL si no se entregó)
    dias_retraso        INT,                       -- entrega - fecha estimada
    CONSTRAINT PK_FACT_VENTAS PRIMARY KEY (venta_key),
    CONSTRAINT FK_VENTAS_PRODUCTO FOREIGN KEY (producto_key) REFERENCES DIM_PRODUCTO (producto_key),
    CONSTRAINT FK_VENTAS_VENDEDOR FOREIGN KEY (vendedor_key) REFERENCES DIM_VENDEDOR (vendedor_key),
    CONSTRAINT FK_VENTAS_CLIENTE  FOREIGN KEY (cliente_key)  REFERENCES DIM_CLIENTE  (cliente_key),
    CONSTRAINT FK_VENTAS_TIEMPO   FOREIGN KEY (tiempo_key)   REFERENCES DIM_TIEMPO   (tiempo_key)
);

-- Grano: un pago de un pedido (fila de olist_order_payments)
-- Fuente: olist_order_payments + olist_orders
CREATE TABLE FACT_PAGOS (
    pago_key            INT            NOT NULL,
    cliente_key         INT            NOT NULL,
    tiempo_key          INT            NOT NULL,   -- fecha de compra
    tipo_pago_key       INT            NOT NULL,
    order_id            VARCHAR(32)    NOT NULL,   -- dimensión degenerada
    payment_sequential  SMALLINT       NOT NULL,   -- dimensión degenerada
    monto_pago          DECIMAL(10,2)  NOT NULL,
    numero_cuotas       SMALLINT       NOT NULL,
    contador_pago       SMALLINT       NOT NULL DEFAULT 1,
    CONSTRAINT PK_FACT_PAGOS PRIMARY KEY (pago_key),
    CONSTRAINT FK_PAGOS_CLIENTE   FOREIGN KEY (cliente_key)   REFERENCES DIM_CLIENTE   (cliente_key),
    CONSTRAINT FK_PAGOS_TIEMPO    FOREIGN KEY (tiempo_key)    REFERENCES DIM_TIEMPO    (tiempo_key),
    CONSTRAINT FK_PAGOS_TIPO_PAGO FOREIGN KEY (tipo_pago_key) REFERENCES DIM_TIPO_PAGO (tipo_pago_key)
);

-- Índices sobre las claves foráneas para acelerar las consultas
CREATE INDEX IX_VENTAS_PRODUCTO ON FACT_VENTAS (producto_key);
CREATE INDEX IX_VENTAS_VENDEDOR ON FACT_VENTAS (vendedor_key);
CREATE INDEX IX_VENTAS_CLIENTE  ON FACT_VENTAS (cliente_key);
CREATE INDEX IX_VENTAS_TIEMPO   ON FACT_VENTAS (tiempo_key);
CREATE INDEX IX_PAGOS_CLIENTE   ON FACT_PAGOS  (cliente_key);
CREATE INDEX IX_PAGOS_TIEMPO    ON FACT_PAGOS  (tiempo_key);
CREATE INDEX IX_PAGOS_TIPO_PAGO ON FACT_PAGOS  (tipo_pago_key);

-- Datos fijos de DIM_TIPO_PAGO (los 5 valores que trae el dataset)
INSERT INTO DIM_TIPO_PAGO (tipo_pago_key, codigo, descripcion, grupo) VALUES (1, 'credit_card', 'Tarjeta de crédito', 'Tarjeta');
INSERT INTO DIM_TIPO_PAGO (tipo_pago_key, codigo, descripcion, grupo) VALUES (2, 'debit_card',  'Tarjeta de débito',  'Tarjeta');
INSERT INTO DIM_TIPO_PAGO (tipo_pago_key, codigo, descripcion, grupo) VALUES (3, 'boleto',      'Boleto bancario',    'Efectivo');
INSERT INTO DIM_TIPO_PAGO (tipo_pago_key, codigo, descripcion, grupo) VALUES (4, 'voucher',     'Voucher / cupón',    'Otro');
INSERT INTO DIM_TIPO_PAGO (tipo_pago_key, codigo, descripcion, grupo) VALUES (5, 'not_defined', 'No definido',        'Otro');
