-- À exécuter dans le point de terminaison SQL analytics de lh_gold (nouvelle requête SQL).
-- Il est en lecture seule sur les données, mais on peut y créer des vues.

CREATE OR ALTER VIEW dbo.v_ventes_mensuelles AS
SELECT d.annee, d.annee_mois, a.origine,
       COUNT(DISTINCT a.order_id) AS commandes,
       SUM(a.prix)                AS ca
FROM dbo.fait_articles a
JOIN dbo.dim_date d ON d.date_cle = a.date_cle
WHERE a.statut NOT IN ('canceled', 'unavailable')
GROUP BY d.annee, d.annee_mois, a.origine;
GO
CREATE OR ALTER VIEW dbo.v_retards_par_region AS
SELECT d.annee, c.region,
       COUNT(*) AS livrees,
       AVG(CASE WHEN f.est_en_retard = 1 THEN 1.0 ELSE 0.0 END) AS taux_retard,
       AVG(CAST(f.delai_livraison_jours AS float)) AS delai_moyen_jours
FROM dbo.fait_commandes f
JOIN dbo.dim_client c ON c.client_cle = f.client_cle
JOIN dbo.dim_date d   ON d.date_cle = f.date_cle
WHERE f.livraison_ts IS NOT NULL
GROUP BY d.annee, c.region;
GO
-- Croissance mensuelle avec une fonction de fenêtre
SELECT annee_mois, ca,
       ca / LAG(ca) OVER (ORDER BY annee_mois) - 1 AS croissance
FROM dbo.v_ventes_mensuelles
WHERE origine = 'olist'
ORDER BY annee_mois;
GO
-- Contrôle : ces totaux doivent être ceux du rapport Power BI
SELECT annee, origine, SUM(commandes) AS commandes, SUM(ca) AS ca
FROM dbo.v_ventes_mensuelles
GROUP BY annee, origine
ORDER BY annee, origine;
GO
