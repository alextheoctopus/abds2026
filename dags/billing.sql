WITH
    toDate(%(month)s) AS m,

    invoices AS
    (
    SELECT
    realty_id,
    deadline,
    sum(price) AS invoice_total
    FROM energosbyt.fact_invoice_dist
    WHERE toStartOfMonth(subtractMonths(deadline, 1)) = m
    GROUP BY realty_id, deadline
    ),

    payments AS
    (
    SELECT
    realty_id,
    invoice_deadline,
    sum(price) AS payment_total
    FROM energosbyt.fact_payments_dist
    WHERE toStartOfMonth(subtractMonths(invoice_deadline, 1)) = m
    GROUP BY realty_id, invoice_deadline
    )

SELECT
    m AS billing_month,
    i.realty_id AS realty_id,
    r.address AS address,
    sum(i.invoice_total) AS charged,
    sum(ifNull(p.payment_total, 0)) AS paid,
    toInt64(charged) - toInt64(paid) AS debt
FROM invoices AS i
    GLOBAL LEFT JOIN payments AS p
ON i.realty_id = p.realty_id
    AND i.deadline = p.invoice_deadline
    GLOBAL INNER JOIN energosbyt.dim_realty_dist AS r
    ON i.realty_id = r.id
GROUP BY i.realty_id, r.address