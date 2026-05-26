// ============================================================
// ff-signal-sf1 — Stream Subscriber (AVEC ATTENTE CONNEXION)
// ============================================================

import { ConnectionPool } from './connection_pool';
import { Config } from '../core/config_loader';
import { Instrument, loadInstruments, getForexInstruments, getCryptoInstruments } from '../data/instruments';
import { ProviderStream } from '../data/market_providers/base_provider';
import { logger } from '../utils/logger';

export class StreamSubscriber {
  private config: Config;
  private connectionPool: ConnectionPool;
  private instruments: Instrument[];
  private subscribed: Map < string, ProviderStream[] > = new Map();
  
  constructor(config: Config, connectionPool: ConnectionPool) {
    this.config = config;
    this.connectionPool = connectionPool;
    this.instruments = loadInstruments(config);
  }
  
  async subscribeAll(): Promise < void > {
    logger.info(`📡 Souscription aux ${this.instruments.length} instruments...`);
    
    // Attendre que les providers soient connectés
    const maxWait = 30; // secondes
    let waited = 0;
    while (waited < maxWait) {
      const status = this.connectionPool.getStatus();
      const itickReady = status.get('itick');
      const binanceReady = status.get('binance');
      
      if (itickReady && binanceReady) {
        logger.info('✅ Tous les providers sont prêts');
        break;
      }
      
      if (waited === 0) {
        logger.info('⏳ Attente de la connexion des providers...');
      }
      
      await new Promise(resolve => setTimeout(resolve, 1000));
      waited++;
    }
    
    const forexInstruments = getForexInstruments(this.instruments);
    const cryptoInstruments = getCryptoInstruments(this.instruments);
    
    // Forex + Or → iTick
    const itickProvider = this.connectionPool.getProvider('itick');
    if (itickProvider && itickProvider.isConnected()) {
      const timeframes = this.config.timeframes.all;
      for (const instrument of forexInstruments) {
        for (const tf of timeframes) {
          const stream: ProviderStream = {
            symbol: instrument.itickSymbol || instrument.symbol,
            timeframe: tf,
            streamType: 'quote',
          };
          itickProvider.subscribe(stream);
          this.addSubscription('itick', stream);
        }
      }
      logger.info(`✅ iTick : ${forexInstruments.length} instruments × ${timeframes.length} TFs souscrits`);
    } else {
      logger.warn('⚠️  iTick non connecté - Forex/Or non souscrits');
    }
    
    // Crypto → Binance
    const binanceProvider = this.connectionPool.getProvider('binance');
    if (binanceProvider && binanceProvider.isConnected()) {
      const timeframes = this.config.timeframes.all;
      for (const instrument of cryptoInstruments) {
        for (const tf of timeframes) {
          const stream: ProviderStream = {
            symbol: instrument.binanceSymbol || instrument.symbol,
            timeframe: tf,
            streamType: 'kline',
          };
          binanceProvider.subscribe(stream);
          this.addSubscription('binance', stream);
        }
      }
      logger.info(`✅ Binance : ${cryptoInstruments.length} instruments × ${timeframes.length} TFs souscrits`);
    } else {
      logger.warn('⚠️  Binance non connecté - Crypto non souscrits');
    }
    
    const total = Array.from(this.subscribed.values()).reduce((sum, arr) => sum + arr.length, 0);
    logger.info(`📊 Total souscriptions: ${total}`);
  }
  
  private addSubscription(providerName: string, stream: ProviderStream): void {
    const existing = this.subscribed.get(providerName) || [];
    existing.push(stream);
    this.subscribed.set(providerName, existing);
  }
}