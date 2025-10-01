import pandas as pd 
import requests 
import matplotlib.pyplot as plt
import numpy as np

def main(period_month:int = 1) -> plt.Figure :
    r =  requests.get("http://172.18.1.65:5678/api/chatbot/response/USD/ai_trinity")
    usd_df  = pd.DataFrame(r.json()['usd_data']).set_index('date')[[ 'close', 'flow_accum']]
    
    usd_df.index = pd.to_datetime(usd_df)
    if period_month > 1:
        usd_df = usd_df[usd_df.index > pd.Timestamp.now() - pd.DateOffset(months=period_month)]
    usd_df.index = pd.to_datetime(usd_df.index).strftime('%Y-%m-%d')
    fig, axs = plt.subplots(2, 1, figsize=(10, 6), sharex=True)

    axs[0].plot(usd_df['close'], label='USD')
    axs[0].set_title('USD price')

    axs[1].plot(usd_df['flow_accum'], label='USD', color='red')
    axs[1].set_title('Predicted Trend')


    x_ticks = np.linspace(0, len(usd_df) - 1 , 5)
    x_labels = [usd_df.index[int(i)] for i in x_ticks]
    for ax in axs:
        ax.set_xticks(x_ticks)
        ax.set_xticklabels(x_labels)

    plt.tight_layout()
    return fig