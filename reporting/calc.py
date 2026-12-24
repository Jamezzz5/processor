import datetime as dt
import logging
import os
import numpy as np
import pandas as pd
import reporting.utils as utl
import reporting.vmcolumns as vmc
import reporting.dictcolumns as dctc

BM_CPM = 'CPM'
BM_CPC = 'CPC'
BM_CPV = 'CPV'
BM_CPCV = 'CPCV'
BM_CPLP = 'CPLP'
BM_CPLP2 = 'CPLP2'
BM_CPLP3 = 'CPLP3'
BM_CPVM = 'CPVM'
BM_AV = 'AV'
BM_FLAT = 'FLAT'
BM_FLAT2 = 'Flat'
BM_FLATIMP = 'FlatImp'
BM_FLATCOUNT = 'FLATCount'
BM_PA = 'Programmaddict'
BM_CPA = 'CPA'
BM_CPACPM = 'CPA/CPM'
BM_CPNUCPSU = 'CPNU/CPSU'
BM_CPE = 'CPE'
BM_CPA2 = 'CPA2'
BM_CPA3 = 'CPA3'
BM_CPA4 = 'CPA4'
BM_CPA5 = 'CPA5'
BM_FLATDATE = 'FlatDate'
BUY_MODELS = [BM_CPM, BM_CPC, BM_CPV, BM_CPCV, BM_CPLP, BM_CPVM, BM_AV, BM_FLAT,
              BM_FLATIMP, BM_FLAT2, BM_FLATCOUNT, BM_PA, BM_CPA, BM_CPA2, 
              BM_CPA3, BM_CPA4, BM_CPA5, BM_FLATDATE, BM_CPACPM, BM_CPNUCPSU,
              BM_CPE, BM_CPLP2, BM_CPLP3]

AGENCY_FEES = 'Agency Fees'
AGENCY_THRESH = 'Agency Fee Threshold'
agency_fee_file = 'agencyfee_threshold.csv'
PROG_FEES = 'Programmatic Fees'
TAXES = 'Taxes'

LINE = 'Line'
START = 'Start Date'
END = 'End Date'
flat_cost_file = 'flat_costs.csv'
FLAT_COLS = [LINE, START, END, vmc.cost]
fee_tier_file = 'agency_fee_tiers.csv'
FEE_RATE = 'Fee Rate'
FEE_ON = 'Fee On'
ON_NET = 'Net'
ON_TOTAL = 'Total'
TAX_RATE = 'Tax Rate'
TIER_COLS = [LINE, vmc.cost, FEE_RATE, FEE_ON, TAX_RATE]

NCF = 'Net Cost Final'
NC_PRE_CAP = 'Net Cost Pre Cap'
TOTAL_COST = 'Total Cost'

CLI_PD = 'Clicks by Placement Date'
IMP_PD = 'Impressions by Placement Date'
PLACE_DATE = 'Placement Date'

DIF_PNC = 'Dif - PNC'
DIF_NC = 'Dif - NC'
DIF_NC_PNC = 'Dif - NC/PNC'
DIF_COL = [DIF_PNC, DIF_NC, DIF_NC_PNC]

NC_CUM_SUM = 'Net Cost CumSum'
NC_SUM_DATE = 'Net Cost Sum Date'
NC_CUM_SUM_MIN_DATE = 'NC_CUMSUMMINDATE'

NC_CUM_SUM_COL = [vmc.date, NC_CUM_SUM]
NC_SUM_DATE_COL = [vmc.date, NC_SUM_DATE]

DROP_COL = ([CLI_PD, NC_CUM_SUM, NC_SUM_DATE, PLACE_DATE,
             NC_CUM_SUM_MIN_DATE] + DIF_COL)


def clicks_by_place_date(df):
    """
    Creates columns 'Impressions by Placement Date' and
    'Clicks by Placement Date' that is percent clicks by placement
    and date for flat buy models

    :param df: The df with placement name, date, buy  model, click columns
    :return: The df with the new columns
    """
    if dctc.PN not in df.columns:
        return df
    df[dctc.PN] = df[dctc.PN].replace(np.nan, 'None')
    df[PLACE_DATE] = (df[vmc.date].astype('U') + df[dctc.PN].astype('U'))
    df_cpd = df.loc[df[dctc.BM].isin([
        BM_FLAT, BM_FLAT2, BM_FLATIMP, BM_FLATCOUNT])]
    if not df_cpd.empty:
        metrics = [vmc.impressions, vmc.clicks]
        df_cpd = (df_cpd.groupby([PLACE_DATE], group_keys=False)[metrics]
                  .apply(lambda x: x / x.astype(float).sum()))
        df_cpd.columns = [IMP_PD, CLI_PD]
        df = pd.concat([df, df_cpd], axis=1)  # type: pd.DataFrame
        for col in [CLI_PD, IMP_PD]:
            df[col] = df[col].replace(np.nan, 0).astype(float)
    return df


def net_cost(df, cost_col=vmc.cost, bm_col=dctc.BM, br_col=dctc.BR):
    if br_col not in df:
        df[br_col] = 0.0
    if df[bm_col] == BM_CPM or df[bm_col] == BM_AV:
        return df[br_col] * (df[vmc.impressions] / 1000)
    elif df[bm_col] == BM_CPC:
        return df[br_col] * df[vmc.clicks]
    elif df[bm_col] == BM_CPV:
        return df[br_col] * df[vmc.views]
    elif df[bm_col] == BM_CPCV:
        return df[br_col] * df[vmc.views100]
    elif df[bm_col] == BM_CPLP:
        return df[br_col] * df[vmc.landingpage]
    elif df[bm_col] == BM_CPVM:
        return df[br_col] * (df[vmc.view_imps] / 1000)
    elif df[bm_col] == BM_PA:
        return df[vmc.cost] / .85
    elif df[bm_col] == BM_CPE:
        if vmc.engagements in df:
            return df[br_col] * df[vmc.engagements]
    elif df[bm_col] == BM_FLAT or df[bm_col] == BM_FLAT2:
        if df[vmc.date] == df[dctc.PD]:
            return df[br_col] * df[CLI_PD]
    elif df[bm_col] == BM_FLATIMP:
        if df[vmc.date] == df[dctc.PD]:
            return df[br_col] * df[IMP_PD]
    elif df[bm_col] == BM_FLATCOUNT:
        return df[br_col] * df[CLI_PD]
    elif df[bm_col] == BM_CPACPM:
        if df[vmc.date] < df[dctc.PD]:
            return df[br_col] * df[vmc.conv1]
        else:
            return df[dctc.BR2] * (df[vmc.impressions] / 1000)
    elif df[bm_col] == BM_CPNUCPSU:
        return (df[br_col] * df[vmc.newuser]) + (df[dctc.BR2] * df[vmc.signup])
    elif df[bm_col] == BM_CPA:
        if vmc.conv1 in df:
            return df[dctc.BR] * df[vmc.conv1]
    elif df[bm_col] == BM_CPA2:
        if df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.conv1]
        else:
            return df[dctc.BR2] * df[vmc.conv1]
    elif df[bm_col] == BM_CPLP2:
        if df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.landingpage]
        else:
            return df[dctc.BR2] * df[vmc.landingpage]
    elif df[bm_col] == BM_CPA3:
        if df[vmc.date] >= df[dctc.PD2]:
            return df[dctc.BR3] * df[vmc.conv1]
        elif df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.conv1]
        elif df[dctc.PD2] > df[vmc.date] >= df[dctc.PD]:
            return df[dctc.BR2] * df[vmc.conv1]
    elif df[bm_col] == BM_CPLP3:
        if df[vmc.date] >= df[dctc.PD2]:
            return df[dctc.BR3] * df[vmc.landingpage]
        elif df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.landingpage]
        elif df[dctc.PD2] > df[vmc.date] >= df[dctc.PD]:
            return df[dctc.BR2] * df[vmc.landingpage]
    elif df[bm_col] == BM_CPA4:
        if df[vmc.date] >= df[dctc.PD3]:
            return df[dctc.BR4] * df[vmc.conv1]
        elif df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.conv1]
        elif df[dctc.PD3] > df[vmc.date] >= df[dctc.PD2]:
            return df[dctc.BR3] * df[vmc.conv1]
        elif df[dctc.PD2] > df[vmc.date] >= df[dctc.PD]:
            return df[dctc.BR2] * df[vmc.conv1]
    elif df[bm_col] == BM_CPA5:
        if df[vmc.date] >= df[dctc.PD4]:
            return df[dctc.BR5] * df[vmc.conv1]
        elif df[vmc.date] < df[dctc.PD]:
            return df[dctc.BR] * df[vmc.conv1]
        elif df[dctc.PD4] > df[vmc.date] >= df[dctc.PD3]:
            return df[dctc.BR4] * df[vmc.conv1]
        elif df[dctc.PD3] > df[vmc.date] >= df[dctc.PD2]:
            return df[dctc.BR3] * df[vmc.conv1]
        elif df[dctc.PD2] > df[vmc.date] >= df[dctc.PD]:
            return df[dctc.BR2] * df[vmc.conv1]
    else:
        return df[cost_col]


def net_cost_calculation(df):
    logging.info('Calculating Net Cost')
    df = clicks_by_place_date(df)
    if dctc.BM not in df.columns:
        logging.warning('{} not in df, continuing.'.format(dctc.BM))
        return df
    for col in [(BM_CPA, vmc.conv1), (BM_CPE, vmc.engagements),
                (BM_CPVM, vmc.view_imps)]:
        if col[0] in df[dctc.BM].unique() and col[1] not in df.columns:
            logging.warning('{} buy model specified '
                            'without conversion {}.'.format(col[0], col[1]))
            df[col[1]] = 0
    calc_ser = df[df[dctc.BM].isin(BUY_MODELS)].apply(net_cost, axis=1)
    if not calc_ser.empty:
        df.loc[calc_ser.index, vmc.cost] = calc_ser
    return df


def read_line_config(file_name, cols, float_cols=(), date_cols=(),
                     path=utl.config_path):
    """The rows of a config file that name a plan line, empty without a
    file and blank where it lacks a column."""
    df = pd.DataFrame()
    if os.path.isfile(os.path.join(path, file_name)):
        df = utl.import_read_csv(file_name, path)
    df = df.reindex(columns=cols)
    for col in float_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    for col in date_cols:
        df[col] = pd.to_datetime(df[col], errors='coerce')
    return df[df[LINE].notna()].reset_index(drop=True)


def flat_costs_by_day(rows):
    """One line's flat cost rows spread evenly over their dates, never below
    zero on a day."""
    parts = []
    for _, row in rows.iterrows():
        days = pd.date_range(row[START], row[END])
        parts.append(pd.Series(row[vmc.cost] / max(len(days), 1), index=days))
    return pd.concat(parts).groupby(level=0).sum().clip(lower=0)


def flat_cost_plan_changes(flats, planned, today):
    """Rows for what each line's plan gained or lost since its flat cost was
    last spread. A change goes on the days from ``today`` on, so days
    already reported keep their cost."""
    changes = []
    for line, rows in flats.groupby(LINE):
        plan = planned.get(line, 0)
        last = rows[END].max()
        start = min(max(today, rows[START].min()), last)
        left = flat_costs_by_day(rows)[start:].sum()
        change = round(max(plan - rows[vmc.cost].sum(), -left), 2)
        if plan > 0 and change:
            changes.append([line, start, last, change])
    return pd.DataFrame(changes, columns=FLAT_COLS)


def share_flat_cost(df, own, delivered, by_day):
    """Put a line's daily cost on the rows it delivered that day, by
    impressions and else clicks. A day with none gets a row of its own,
    returned beside the df."""
    df.loc[own, vmc.cost] = 0.0
    live = df[own & delivered]
    days = live[vmc.date]
    weight = pd.Series(1.0, index=live.index)
    for col in [vmc.clicks, vmc.impressions]:
        if col in live.columns:
            count = live[col].fillna(0)
            counted = count.groupby(days).transform('sum') > 0
            weight = count.where(counted, weight)
    share = weight / weight.groupby(days).transform('sum')
    df.loc[live.index, vmc.cost] = (days.map(by_day) * share).fillna(0)
    idle = by_day[~by_day.index.isin(days)]
    added = df.loc[[df.loc[own, dctc.PNC].idxmax()] * len(idle)].copy()
    added[[x for x in vmc.datafloatcol if x in df.columns]] = np.nan
    added[vmc.date], added[vmc.cost] = idle.index, idle.values
    added[dctc.PNC] = 0.0
    return df, added


def flat_cost_calculation(df, today=None):
    """Spread the planned net cost of each line in the flat cost file evenly
    over its dates. The current day counts once a source has reported it."""
    flats = read_line_config(flat_cost_file, FLAT_COLS, [vmc.cost],
                             [START, END])
    flats = flats.dropna().query(f'`{START}` <= `{END}`')
    if flats.empty or dctc.PFPN not in df.columns:
        return df
    logging.info('Calculating Flat Costs')
    today = pd.Timestamp(today or dt.date.today())
    df = utl.data_to_type(df, float_col=[vmc.cost, dctc.PNC])
    planned = df.groupby(dctc.PFPN)[dctc.PNC].sum()
    changes = flat_cost_plan_changes(flats, planned, today)
    if not changes.empty:
        flats = pd.concat([flats, changes], ignore_index=True)
        utl.write_file(flats, os.path.join(utl.config_path, flat_cost_file),
                       atomic=True)
    delivered = pd.Series(False, index=df.index)
    if vmc.vendorkey in df.columns:
        delivered = df[vmc.vendorkey].notna() & ~utl.reach_rows(df)
    if not (df.loc[delivered, vmc.date] >= today).any():
        today -= pd.Timedelta(days=1)
    added = []
    for line, rows in flats.groupby(LINE):
        own = df[dctc.PFPN] == line
        if not own.any():
            logging.warning(f'{line} has a flat cost but is not in the plan '
                            'or the data.')
            continue
        df, new = share_flat_cost(df, own, delivered,
                                  flat_costs_by_day(rows)[:today])
        added.append(new)
    return pd.concat([df, *added], ignore_index=True)


def net_plan_comp(df, p_col=dctc.PFPN, n_cost=vmc.cost, p_cost=dctc.PNC):
    df = utl.data_to_type(df, float_col=[p_cost])
    for col in [p_cost, vmc.cost]:
        if col not in df.columns:
            df[col] = 0
    df[p_cost] = df[p_cost].fillna(0)
    nc_pnc = df.copy()
    if dctc.UNC in df.columns:
        uncapped = df[dctc.UNC].astype(str).str.lower() == 'true'
        nc_pnc = df[~uncapped]
    if p_col not in nc_pnc.columns:
        logging.warning('{} not in df, continuing.'.format(p_col))
        return df
    nc_pnc = nc_pnc.groupby(p_col)[[p_cost, n_cost]].sum()
    nc_pnc = nc_pnc[nc_pnc[p_cost] > 0]
    if p_cost not in nc_pnc.columns:
        nc_pnc[p_cost] = 0
    nc_pnc[DIF_NC_PNC] = nc_pnc[n_cost] - nc_pnc[p_cost]
    nc_pnc = nc_pnc.reset_index()
    nc_pnc.columns = [p_col] + DIF_COL
    df = df.merge(nc_pnc, on=p_col, how='left')
    return df


def net_cum_sum(df, p_col=dctc.PFPN, n_cost=vmc.cost):
    """
    Calculates the cumulative sum by date and p_col, summing n_cost

    :param df: The dataframe with the columns to perform the calculation
    :param p_col: The column to group by withe date as a string
    :param n_cost: The column to sum
    :return: The df with the calculation made in the cumulative sum column
    """
    df = utl.data_to_type(df, float_col=[n_cost])
    nc_cum_sum = (df.groupby([p_col, vmc.date])[n_cost].sum()
                  .groupby(level=[0]).cumsum()).reset_index()
    nc_cum_sum.columns = [p_col] + NC_CUM_SUM_COL
    df = df.merge(nc_cum_sum, on=[p_col, vmc.date], how='left')
    return df


def net_sum_date(df, p_col=dctc.PFPN, n_cost=vmc.cost):
    nc_sum_date = df.groupby([p_col, vmc.date])[n_cost].sum().reset_index()
    nc_sum_date.columns = [p_col] + NC_SUM_DATE_COL
    df = df.merge(nc_sum_date, on=[p_col, vmc.date], how='left')
    return df


def net_cost_final(df, p_col=dctc.PFPN, n_cost=vmc.cost):
    dim_cols = [vmc.date, p_col]
    tdf = df[df[NC_CUM_SUM] > df[DIF_PNC]][dim_cols]
    tdf = tdf.groupby([p_col]).min().reset_index()
    if not tdf.empty:
        tdf = tdf[dim_cols]
        tdf[NC_CUM_SUM_MIN_DATE] = True
        df = df.merge(tdf, on=[p_col, vmc.date], how='left')
        df[NCF] = np.where(df[NC_CUM_SUM] > df[DIF_PNC],
                           (np.where(df[NC_CUM_SUM_MIN_DATE] == True,
                                     (df[n_cost] -
                                      (df[n_cost] / (df[NC_SUM_DATE])) *
                                      (df[NC_CUM_SUM] - df[DIF_PNC])),
                                     0)),
                           df[vmc.cost])
    else:
        df[NC_CUM_SUM_MIN_DATE] = 0
        df[NCF] = df[n_cost]
    df = utl.col_removal(df, 'Raw Data', DROP_COL, warn=False)
    return df


def net_cost_final_calculation(df, p_col=dctc.PFPN, n_cost=vmc.cost,
                               p_cost=dctc.PNC):
    """
    Caps a metric at another metric based on a grouped dimension column

    :param df: The dataframe with all metrics/dimensions
    :param p_col: The column with the dimension to group by
    :param n_cost: The column with the metric to be capped
    :param p_cost: The column with the metric to cap at
    :return: The dataframe with the metric capped under Net Cost Final
    """
    logging.info('Calculating Net Cost Final')
    if p_col not in df.columns:
        logging.warning('{} not in df, could not calculate.'.format(p_col))
        return df
    df = net_plan_comp(df, p_col=p_col, n_cost=n_cost, p_cost=p_cost)
    df = net_cum_sum(df, p_col=p_col, n_cost=n_cost)
    df = net_sum_date(df, p_col=p_col, n_cost=n_cost)
    df = net_cost_final(df, p_col=p_col, n_cost=n_cost)
    return df


def agency_fees_calculation(df):
    logging.info('Calculating Agency Fees')
    if dctc.AGF not in df.columns:
        logging.warning('Agency Fee Rates not in dict.  '
                        'Update dict and run again to calculate agency fees.')
        return df
    threshold = utl.import_read_csv(agency_fee_file, utl.config_path)
    df = utl.data_to_type(df, float_col=[NCF, dctc.AGF])
    if not df.empty and not threshold.empty:
        threshold = threshold[AGENCY_THRESH].fillna(0).astype(float).values[0]
        threshold = (df[NCF].sum() - threshold) / df[NCF].sum()
        df[dctc.AGF] = df[dctc.AGF] * threshold
    df[AGENCY_FEES] = df[dctc.AGF] * df[NCF]
    return df


def tier_cost(spent, sizes, rates):
    """What a line owes on ``spent``, a number or a series, where each rate
    covers its size of spend and the last one the rest."""
    owed, start = 0, 0
    for size, rate in zip([*sizes[:-1], np.inf], rates):
        owed += np.clip(spent - start, 0, size) * rate
        start += size
    return owed


def tiered_fees_calculation(df):
    """Set Agency Fees and Taxes on the lines in the fee tier file. A day
    that crosses into the next tier pays each rate on its own part."""
    tiers = read_line_config(fee_tier_file, TIER_COLS,
                             [vmc.cost, FEE_RATE, TAX_RATE])
    if tiers.empty or not {dctc.PFPN, NCF}.issubset(df.columns):
        return df
    logging.info('Calculating Agency Fee Tiers')
    df = utl.data_to_type(df, float_col=[NCF, AGENCY_FEES, dctc.AGF])
    for col in [AGENCY_FEES, dctc.AGF, TAXES]:
        if col not in df.columns:
            df[col] = 0.0
    tiers = tiers.fillna({vmc.cost: np.inf, FEE_RATE: 0, TAX_RATE: 0})
    on_total = tiers[FEE_ON] == ON_TOTAL
    tiers.loc[on_total, FEE_RATE] /= 1 - tiers.loc[on_total, FEE_RATE]
    for line, steps in tiers.groupby(LINE):
        own = df[dctc.PFPN] == line
        daily = df[own].groupby(vmc.date)[NCF].sum()
        spent = daily.cumsum()
        sizes = steps[vmc.cost].tolist()
        for col, rate_col in [(dctc.AGF, FEE_RATE), (TAXES, TAX_RATE)]:
            owed = [tier_cost(x, sizes, steps[rate_col])
                    for x in (spent, spent - daily)]
            rate = (owed[0] - owed[1]) / daily.replace(0, np.nan)
            df.loc[own, col] = df.loc[own, vmc.date].map(rate).fillna(0)
        df.loc[own, AGENCY_FEES] = df.loc[own, dctc.AGF] * df.loc[own, NCF]
        df.loc[own, TAXES] *= df.loc[own, NCF]
    return df


def prog_fees_calculation(df):
    logging.info('Calculating {}'.format(PROG_FEES))
    if dctc.PGF not in df.columns:
        msg = '{} Rates not in dict and were not calculated.'.format(PROG_FEES)
        logging.warning(msg)
        return df
    df = utl.data_to_type(df, float_col=[NCF, dctc.PGF])
    df[PROG_FEES] = df[dctc.PGF] * df[NCF]
    return df


def total_cost_calculation(df):
    logging.info('Calculating Total Cost')
    if AGENCY_FEES not in df.columns:
        logging.warning('Agency Fees not in dataframe.  '
                        'Update dict and run again to calculate total cost.')
        return df
    df = utl.data_to_type(df, float_col=[NCF, AGENCY_FEES, vmc.AD_COST,
                                         vmc.dcm_service_fee, vmc.REP_COST,
                                         vmc.VER_COST, PROG_FEES, TAXES])
    df[TOTAL_COST] = df[NCF] + df[AGENCY_FEES]
    cost_cols = [vmc.AD_COST, vmc.dcm_service_fee, vmc.REP_COST, vmc.VER_COST,
                 PROG_FEES, TAXES]
    for col in cost_cols:
        if col in df.columns:
            df[TOTAL_COST] += df[col]
    return df


class MetricCap(object):
    def __init__(self, config_file='config/cap_config.csv'):
        self.file_name = 'file_name'
        self.file_dim = 'file_dim'
        self.file_metric = 'file_metric'
        self.proc_dim = 'processor_dim'
        self.proc_metric = 'processor_metric'
        self.temp_metric = None
        self.pdf = pd.DataFrame()
        self.c = None
        self.config = utl.import_read_csv(config_file)
        self.config = self.config.to_dict(orient='index')

    def get_cap_file(self, c):
        pdf = utl.import_read_csv(c[self.file_name])
        p_dict = self.col_dict(c)
        self.pdf = pdf.rename(columns=p_dict)
        return self.pdf

    def col_dict(self, c):
        self.temp_metric = c[self.proc_metric] + ' - TEMP'
        p_dict = {c[self.file_dim]: c[self.proc_dim],
                  c[self.file_metric]: self.temp_metric}
        return p_dict

    def combine_cap_file_with_df(self, df, c):
        pdf = self.get_cap_file(c)
        cols = [x for x in pdf.columns if x not in ['level_0', 'index']]
        pdf = pdf[cols].reset_index(drop=True)
        df = df.loc[:, ~df.columns.duplicated()].copy()
        df = pd.concat([df, pdf], sort=True)
        return df

    def apply_cap(self, df, c, final_calculation=True):
        logging.info('Calculating metric cap from: '
                     '{}'.format(c[self.file_name]))
        df = self.combine_cap_file_with_df(df, c)
        if not final_calculation:
            return df
        df = net_cost_final_calculation(df, p_col=c[self.proc_dim],
                                        p_cost=self.temp_metric)
        df = df[~df[dctc.FPN].isnull()].copy()
        if NC_PRE_CAP not in df.columns:
            df[NC_PRE_CAP] = df[vmc.cost]
        if NCF in df.columns:
            df[vmc.cost] = df[NCF]
        df = utl.col_removal(df, 'Raw Data', [self.temp_metric])
        return df

    def apply_all_caps(self, df, final_calculation=True):
        if self.config:
            for cfg in self.config:
                self.c = self.config[cfg]
                df = self.apply_cap(df, self.c, final_calculation)
        return df


def calculate_cost(df):
    if df.empty:
        logging.warning('Dataframe empty, costs not calculated.')
        return df
    for col in [vmc.cost, vmc.views]:
        if col not in df.columns:
            df[col] = 0
    df = net_cost_calculation(df)
    df = flat_cost_calculation(df)
    df = MetricCap().apply_all_caps(df)
    df = net_cost_final_calculation(df)
    df = agency_fees_calculation(df)
    df = tiered_fees_calculation(df)
    df = prog_fees_calculation(df)
    df = total_cost_calculation(df)
    return df


def calculate_weight_z_score(df, weights_dict):
    zscore_suffix = '_zscore'
    means = df.mean(axis=0)
    stds = df.std(axis=0)
    zscores = ((df - means) / stds)
    output_df = df.merge(zscores, left_index=True, right_index=True,
                         suffixes=("", zscore_suffix)).sort_index(axis=1)
    for col_type in weights_dict:
        cols = [col for col in weights_dict[col_type]
                if col in zscores.columns]
        weights = pd.Series({k: v for k, v in weights_dict[col_type].items()
                             if k in zscores.columns})
        output_df[col_type] = zscores[cols].fillna(0).dot(weights)
    output_df = output_df.reset_index()
    return output_df
