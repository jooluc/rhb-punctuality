-- Monatliche Pünktlichkeit vorberechnen, statt bei jedem Seitenaufruf
-- die ganze Tabelle rhb_istdaten zu durchsuchen (zu langsam für das
-- 3-s-Limit anonymer Besucher). Wird vom ETL nach jedem Lauf aktualisiert.

-- 1. Vorberechnete Monatswerte
create materialized view if not exists public.rhb_puenktlichkeit_monat_mv as
select
  to_char(betriebstag, 'YYYY-MM') as monat,
  round(avg(case when puenktlich then 1.0 else 0.0 end) * 100, 1) as puenktlichkeit
from public.rhb_istdaten
group by to_char(betriebstag, 'YYYY-MM');

-- Nötig für "refresh ... concurrently" (Website bleibt während dem Refresh lesbar)
create unique index if not exists rhb_puenktlichkeit_monat_mv_monat_idx
  on public.rhb_puenktlichkeit_monat_mv (monat);

grant select on public.rhb_puenktlichkeit_monat_mv to anon, authenticated;

-- 2. Bestehende Funktion für die Website: gleiche Signatur, liest jetzt nur noch die Monatswerte
create or replace function public.rhb_puenktlichkeit_pro_monat()
returns table(monat text, puenktlichkeit numeric)
language sql
stable
as $$
  select monat, puenktlichkeit
  from public.rhb_puenktlichkeit_monat_mv
  order by monat;
$$;

-- 3. Refresh-Funktion für den ETL (nur mit dem Service-Key aufrufbar)
create or replace function public.refresh_rhb_monat_cache()
returns void
language plpgsql
security definer
set search_path = ''
as $$
begin
  refresh materialized view concurrently public.rhb_puenktlichkeit_monat_mv;
end;
$$;

revoke execute on function public.refresh_rhb_monat_cache() from public, anon, authenticated;
grant execute on function public.refresh_rhb_monat_cache() to service_role;
