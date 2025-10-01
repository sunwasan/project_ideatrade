from functools import reduce
import pandas as pd

from matplotlib import pyplot as plt
import seaborn as sns
import numpy as np
import matplotlib

matplotlib.use('Agg')


rename_symbol = {
    "COM7" :  "_COM7"
}

def main(symbol: str, data_dict: dict, period_month: int = 1) -> plt.Figure:
    symbol = symbol.upper().strip()
    if symbol in rename_symbol:
        symbol = rename_symbol[symbol]
    sns.set_style('darkgrid')
    plt.rcParams['font.family'] = 'Tahoma'
    
    data = data_dict
    key2df = stock_dict_to_df(data)
    
    start_date = pd.to_datetime('today') - pd.DateOffset(months=period_month)

    df = key2df['df']
    all_59_df = key2df['all_59']
    all_246_df = key2df['all_246']
    
    fig, axs = plt.subplots(3, 2, figsize=(20, 10), sharex=True)

    # Price 
    price_ax = axs[0, 0]  
    price_ax.set_title("Price (THB)")
    
    try:
        align_date_price = align_date(df, start_date)['price']
        align_date_price = pd.to_numeric(align_date_price, errors='coerce')
        align_date_price.plot(ax=price_ax)
        block_5(align_date_price.index, align_date_price.values, df['price'], price_ax)
    except Exception as e:
        pass

    # Peak 
    peak_ax = axs[0, 1]
    peak_ax.set_title("Peak")

    try:
        align_date_peak = align_date(df, start_date)['swap']
        align_date_peak = pd.to_numeric(align_date_peak, errors='coerce')
        align_date_peak.plot(ax=peak_ax, color='black')
        block_5(align_date_peak.index, align_date_peak.values, df['swap'], peak_ax, reverse_color=True)
    except:
        pass

    # Predict Trend
    pred_ax = axs[1, 0]
    pred_ax.set_title("Predict Trend")

    try:
        align_date_flow_accum = align_date(df, start_date)['flow_accum']
        align_date_flow_accum = pd.to_numeric(align_date_flow_accum, errors='coerce')
        align_date_flow_accum.plot(ax=pred_ax, color='green')
        block_5(align_date_flow_accum.index, align_date_flow_accum.values, df['flow_accum'], pred_ax, reverse_color=True)
    except:
        pass

    # ผู้บริหาร
    rep_59_ax = axs[1, 1]
    rep_59_ax.set_title("ผู้บริหาร")

    try:
        align_date_all_59 = align_date(all_59_df, start_date)
        for col in all_59_df.columns:
            if col == 'time':
                continue
            align_date_all_59[col] = pd.to_numeric(align_date_all_59[col], errors='coerce')
            align_date_all_59[col].plot(ax=rep_59_ax)
    except:
        pass

    # ผู้ถือหุ้น
    rep_246_ax = axs[2, 0]
    rep_246_ax.set_title('ผู้ถือหุ้น')

    try:
        align_date_all_246 = align_date(all_246_df, start_date)
        for col in all_246_df.columns:
            if col == 'time':
                continue
            align_date_all_246[col] = pd.to_numeric(align_date_all_246[col], errors='coerce')
            align_date_all_246[col].plot(ax=rep_246_ax)
    except:
        pass

    # %short 
    short_ax = axs[2, 1]
    short_ax.set_title('%short')
    try:
        align_date_short = align_date(df, start_date)['short']
        align_date_short = pd.to_numeric(align_date_short, errors='coerce')
        align_date_short.plot(ax=short_ax, color='purple')
        short_ax.legend(loc='upper left', bbox_to_anchor=(-0.01, 1.1))

        try:
            ax2 = short_ax.twinx()
            align_date_outshort = align_date(df, start_date)['outstanding_short']
            align_date_outshort = pd.to_numeric(align_date_outshort, errors='coerce')
            align_date_outshort.ffill().plot(ax=ax2, color='red')
            block_5(align_date_short.index, align_date_outshort.values, df['outstanding_short'].dropna(), ax2)
            ax2.legend(loc='upper right', bbox_to_anchor=(1, 1.1))

        except Exception as e:
            print(e)
            pass
    except Exception as e:
        pass

    x_ind = np.linspace(0, len(align_date_price) - 1, 5)
    x_ticks = [align_date_price.index[int(i)] for i in x_ind]
    axs[0, 0].set_xticks(x_ind, x_ticks)

    for i in range(3):
        for ax in axs[i]:
            ax.text(0.5, 0.5, symbol, fontsize=20, alpha=0.3, ha='center', va='center', transform=ax.transAxes)
    
    plt.tight_layout()
    return fig

def stock_dict_to_df(data_dict: dict) -> dict:
    used_col = ['price', 'swap', 'flow_accum', 'short', 'outstanding_short']
    data = data_dict
    
    dataframes = [pd.DataFrame(data[key]).dropna().rename(columns={'value': key}) for key in used_col if len(data[key]) > 0]
    merged_df = reduce(lambda left, right: pd.merge(left, right, on='time', how='left'), dataframes)
    merged_df = merged_df.ffill()
    all_59_df = pd.DataFrame()
    all_246_df = pd.DataFrame()

    merged_df.drop_duplicates(subset=['time'], inplace=True)
    all_59 = data['all_59']
    if isinstance(all_59, list) and len(all_59) > 0:
        all_59_df = reduce(lambda left, right: pd.merge(left, right, on='time', how='left'), [pd.DataFrame(all_59[i]).rename(columns={'value': f'59_{i+1}'}) for i in range(len(all_59))])

    all_246 = data['all_246']
    if isinstance(all_246, list) and len(all_246) > 0:
        all_246_df = reduce(lambda left, right: pd.merge(left, right, on='time', how='left'), [pd.DataFrame(all_246[i]).rename(columns={'value': f'246_{i+1}'}) for i in range(len(all_246))])
 
    merged_df['time'] = merged_df['time'].astype(str)
    try:
        all_246_df['time'] = all_246_df['time'].astype(str)
    except:
        pass
    
    try:
        all_59_df['time'] = all_59_df['time'].astype(str)
    except:
        pass
 
    key2df = {
        'df': merged_df,
        'all_59': all_59_df,
        'all_246': all_246_df
    }
    
    return key2df

def align_date(df, start_date):
    df['time'] = pd.to_datetime(df['time'])
    df = df.loc[df['time'] >= start_date]
    df['time'] = df['time'].dt.strftime('%Y-%m-%d')
    df.set_index('time', inplace=True)
    return df

def binning_5(values: list):
    min_val = min(values)
    max_val = max(values)
    
    range_val = max_val - min_val
    
    range_1 = min_val + range_val * 0.2
    range_2 = min_val + range_val * 0.4
    range_3 = min_val + range_val * 0.6
    range_4 = min_val + range_val * 0.8
    
    return min_val, range_1, range_2, range_3, range_4, max_val

def block_5(index, period_values, values, ax, reverse_color: bool = False):
    color_order = ['blue', 'green', 'yellow', 'orange', 'red']
    if reverse_color:
        color_order = color_order[::-1]
        
    values = values.dropna().values
    values = [float(i) for i in values if i is not None]
    min_val, range_1, range_2, range_3, range_4, max_val = binning_5(values)

    low_color = color_order[0]
    low_mid_color = color_order[1]
    mid_color = color_order[2]
    high_mid_color = color_order[3]
    high_color = color_order[4]

    block2interval = {
        (max_val, range_4): high_color,
        (range_4, range_3): high_mid_color,
        (range_3, range_2): mid_color,
        (range_2, range_1): low_mid_color,
        (range_1, min_val): low_color
    }

    min_period_val = min(period_values)
    max_period_val = max(period_values)

    new_interval = {}

    for k, v in block2interval.items():
        max_interval, min_interval = k
        if min_period_val >= min_interval and min_period_val <= max_interval:
            min_interval = min_period_val
            
        if max_period_val >= min_interval and max_period_val <= max_interval:
            max_interval = max_period_val
            
        if min_interval < min_period_val or max_interval > max_period_val:
            continue
        
        new_interval[(min_interval, max_interval)] = v         
            
    for k, v in new_interval.items():
        min_interval, max_interval = k
        ax.fill_between(index, min_interval, max_interval, color=v, alpha=0.3)
    return ax