import matplotlib.pyplot as plt
import pandas as pd



def main(symbol:str,data_dict:dict,  period_month:int = 1) -> plt.Figure:
    
    s50_data = data_dict['s50_data']
    data = data_dict['data']
    
    plt.rcParams['font.family'] = 'Tahoma'

    def process_data(data, period_month:int = 1):
        df = pd.DataFrame(data)
        df['time'] = pd.to_datetime(df['time'])
        df = df.set_index('time')
        
        prev_month = pd.to_datetime('today') - pd.DateOffset(months=period_month)
        df = df.loc[df.index > prev_month]
        
        return df

    def process_midtrend(data, period_month:int = 1):
        mid_trend_df =  pd.DataFrame(data)
        mid_trend_df = mid_trend_df.rename(columns = {'date':'time', 'outstandingper':'value'} ).drop(columns = 'close')
        mid_trend_df['time'] = pd.to_datetime(mid_trend_df['time'])

        prev_month = pd.to_datetime('today') - pd.DateOffset(months=period_month)
        mid_trend_df = mid_trend_df.loc[mid_trend_df['time'] > prev_month]
        
        mid_trend_df = mid_trend_df.set_index('time')
        
        return mid_trend_df
    
    
    price_data = data['price'][0]

    confirm_up_down = data['flow']
    
    
    if len(s50_data) > 0:
        
        confirm_up_down_s50 = s50_data['flow_s50']

        trend = s50_data['mksum_s50'][0]

        mid_trend = s50_data['mid_trend']
        
        tm = s50_data['tm_s50']

        popular = s50_data['transac_s50']
        
        s50_scoring = data['s50_scoring']

    else:
        
        
        tm = data['tm']
        
        popular = data['transac']
        

    interesting = data['ba']
    
    # ------------------------------- process data ------------------------------- #
    
    try:
        price_df = process_data(price_data, period_month)
    except:
        pass

    try:
        confirm_up_down_df = process_data(confirm_up_down, period_month)
    except:
        pass

    try:
        confirm_up_down_s50_df = process_data(confirm_up_down_s50, period_month)
    except:
        pass

    try:
        trend_df = process_data(trend, period_month)
    except:
        pass

    try:
        mid_trend_df =  process_midtrend(mid_trend, period_month)
    except:
        pass

    try:
        s50_scoring_df = process_data(s50_scoring, period_month)
    except:
        pass

    try:
        tm_dfs = [process_data(t, period_month) for t in tm]
    except:
        pass

    try:
        popular_df = [process_data(p, period_month) for p in popular]
    except:
        pass

    try:
        interesting_df = [process_data(i, period_month) for i in interesting]
    except:
        pass
    
    # -------------------------------- Plot Image -------------------------------- #
    
    fig, axs = plt.subplots(3,3, figsize= (20,10), sharex=True)


    main_linewidth = 2


    # Price 
    axs[0,0].set_title('Price')
    try:
        axs[0,0].plot(price_df, linewidth = main_linewidth, color='blue')
    except:
        pass

    # Confirm Up Down
    axs[0,1].set_title('Confirm Up Down')
    try:
        axs[0,1].plot(confirm_up_down_df, linewidth = main_linewidth, color='black')
    except:
        pass

    # Confirm Up Down S50
    axs[0,2].set_title('Confirm Up Down S50')
    try:
        axs[0,2].plot(confirm_up_down_s50_df, linewidth = main_linewidth, color='purple')
    except:
        pass

    # Trend
    axs[1,0].set_title('Trend')
    try:
        axs[1,0].plot(trend_df, linewidth = main_linewidth, color='green')
    except:
        pass

    # Mid Trend
    axs[1,1].set_title('Mid Trend')
    try:
        axs[1,1].plot(mid_trend_df, linewidth = main_linewidth, color='red')
    except:
        pass

    # S50 Scoring
    axs[1,2].set_title('S50 Scoring')
    try:
        axs[1,2].plot(s50_scoring_df, linewidth = main_linewidth, color='orange')
    except:
        pass

    # TM
    axs[2,0].set_title('Tick Match')
    try:
        for ind, tm_df in enumerate(tm_dfs):
            
            if ind % 2 == 0:
                color = 'red'
            else:
                color = 'green'
                
            if ind > 1:
                linestyle = '--'
                line_width_ = 1
            else:
                linestyle = '-'
                line_width_ = main_linewidth
            
            
            axs[2,0].plot(tm_df, linewidth = line_width_, color=color, linestyle=linestyle)
    except:
        pass

    axs[2,1].set_title('กระแส')
    try:
        for ind, popular_df_ in enumerate(popular_df):
            if ind % 2 == 0:
                color = 'red'
            else:
                color = 'green'
            
            if ind > 1:
                linestyle = '--'
                line_width_ = 1
            else:
                linestyle = '-'
                line_width_ = main_linewidth    
            
            axs[2,1].plot(popular_df_, linewidth = line_width_, color=color, linestyle=linestyle)
    except:
        pass

    axs[2,2].set_title('ความน่าสนใจ')
    try:
        for ind, interesting_df_ in enumerate(interesting_df):
            if ind % 2 == 0:
                color = 'red'
            else:
                color = 'green'
            
            if ind > 1:
                linestyle = '--'
                line_width_ = 1
            else:
                linestyle = '-'
                line_width_ = main_linewidth    
            
            axs[2,2].plot(interesting_df_, linewidth = line_width_, color=color, linestyle=linestyle)
    except:
        pass



    # -------------------------------- Config Fig -------------------------------- #

    fig.tight_layout()
    xticks = price_df.index[::int(len(price_df)/4)]
    axs[0,0].set_xticks(xticks)

    for i in range(3):
        for ax in axs[i]:
            ax.grid(True)
            ax.text(0.5, 0.5, symbol, fontsize=20, alpha=0.3, ha='center', va='center', transform=ax.transAxes)

    return fig


