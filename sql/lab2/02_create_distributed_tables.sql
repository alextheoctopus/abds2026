-- Лабораторная №2: Distributed-обёртки.
-- Для fact_* ключ фиксирован: (realty_id - 1) % 3.
-- Для dim_* используем id: версии одной сущности попадают на один шард.
CREATE TABLE IF NOT EXISTS energosbyt.dim_realty_dist ON CLUSTER energosbyt
AS energosbyt.dim_realty
ENGINE = Distributed('energosbyt', 'energosbyt', 'dim_realty', (id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.dim_gauges_dist ON CLUSTER energosbyt
AS energosbyt.dim_gauges
ENGINE = Distributed('energosbyt', 'energosbyt', 'dim_gauges', (id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.dim_tariffs_dist ON CLUSTER energosbyt
AS energosbyt.dim_tariffs
ENGINE = Distributed('energosbyt', 'energosbyt', 'dim_tariffs', (id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.dim_users_dist ON CLUSTER energosbyt
AS energosbyt.dim_users
ENGINE = Distributed('energosbyt', 'energosbyt', 'dim_users', (id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.fact_gauge_bindings_dist ON CLUSTER energosbyt
AS energosbyt.fact_gauge_bindings
ENGINE = Distributed('energosbyt', 'energosbyt', 'fact_gauge_bindings', (realty_id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.fact_meter_readings_dist ON CLUSTER energosbyt
AS energosbyt.fact_meter_readings
ENGINE = Distributed('energosbyt', 'energosbyt', 'fact_meter_readings', (realty_id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.fact_invoice_dist ON CLUSTER energosbyt
AS energosbyt.fact_invoice
ENGINE = Distributed('energosbyt', 'energosbyt', 'fact_invoice', (realty_id - 1) % 3);

CREATE TABLE IF NOT EXISTS energosbyt.fact_payments_dist ON CLUSTER energosbyt
AS energosbyt.fact_payments
ENGINE = Distributed('energosbyt', 'energosbyt', 'fact_payments', (realty_id - 1) % 3);
