import { flatten } from 'lodash'
import { EventEmitter } from 'events'

import io = require('socket.io-client') 

const SHARED_DATA_SOURCE = process.env.SHARED_DATA_SOURCE;
const SHARED_DATA_SOURCE_SECRET = process.env.SHARED_DATA_SOURCE_SECRET;

/*
	This example is similar to the basic example provided, however 
	in addition it offers reconnection logic, as well as an easier 
	way to process each type of messages. We can use the `subscribe`
	method at any time to subscribe to more channels..
 */


export default class Polygon extends EventEmitter {
	subscriptions: any[];
	apiKey: string;
	connected = false;
	status: string;
	socket: SocketIOClient.Socket;

	constructor() {
		super()
		console.log('Polygon class initialized..')
		console.info('Shared URL:', SHARED_DATA_SOURCE)
		this.socket = io(SHARED_DATA_SOURCE, {
			transports: ['websocket'],
			timeout: 30000,
			reconnection: true,
			reconnectionDelay: 1000,
			reconnectionDelayMax: 5000,
			randomizationFactor: 0.5,
		})
		this.socket.on('connect', () => {
			this.status = 'success'
			this.emit('Status', this.status);
			console.info('Connected to the shared data source:', SHARED_DATA_SOURCE);
			console.info('Emit Shared Secret:', SHARED_DATA_SOURCE_SECRET)
			this.socket.emit('auth', SHARED_DATA_SOURCE_SECRET)
			setTimeout(() => {
				this.socket.emit('subscribe', 'T');
				// this.socket.emit('subscribe', 'AM');
				this.socket.emit('subscribe', 'A');
				this.socket.emit('subscribe', 'ALPACA_LULD');
				this.socket.emit('subscribe', 'ALPACA_STATUS');
			}, 3000);
		})
		this.socket.on('connect_error', (e) => {
			this.socket.io.opts.transports = ["polling", "websocket"];
			this.status = 'error'
			this.emit('Status', this.status);
			console.info('Socket Error:', e)
		})

		this.socket.on('disconnect', () => {
			this.status = 'disconnected'
			this.emit('Status', this.status);
			console.info('Socket Disconnected:')
			setTimeout(() => {
				if (this.status === 'disconnected') { // force connect again
					this.connect()
				}
			}, 1000)
		})
	
		this.socket.on('polygon', (data) => {
			this.onMessage(data)
		})

		this.socket.on('alpaca', (data) => {
			this.onMessageAlpaca(data);
		})

		this.socket.on('reconnect_attempt', () => {
			console.info('Polygon - reconnect_attempt')
		})

		this.socket.on('reconnecting', () => {
			console.info('Polygon - reconnecting')
		})

		this.socket.on('reconnect', () => {
			console.info('Polygon - reconnect')
		})

		this.subscriptions = []

		this.status = 'init'
		this.emit('Status', this.status);
	}

	getStatus() {
		return this.status
	}

	subscribe(channels) {
		// Add to our list of subscriptions:
		this.subscriptions.push(channels)
		this.subscriptions = flatten(this.subscriptions)
	}

	onError(e) {
		this.status = 'error' + e.toString()
		this.emit('Status', this.status);
		console.log('Error:', e)
	}

	onMessage(raw) {
		try {
			const data = JSON.parse(raw)
			// console.info('Polygon Message:', data)
			if (Array.isArray(data)) {
				data.map((msg) => {
					if (msg.ev === 'status') {
						this.status = msg.status
						this.emit('Status', this.status);
						console.log('Status Update:', msg)
					}
					// console.info('Emit:', msg.ev, msg)

					this.emit(msg.ev, msg)
				})
			} else {
				this.emit(data.ev, data)
			}
		} catch (e) {
			console.info('Invalid Polygon Message:', raw)
		}
	}

	onMessageAlpaca(raw) {
		try {
			const data = JSON.parse(raw);
			if (Array.isArray(data)) {
				data.map((msg) => {
					this.emit(msg.T, msg)
				})
			}
		} catch (e) {
			console.info('Invalid Alpaca Message:', raw)
		}
	}

	connect() {
		if (this.socket) {
			this.socket.connect()
		}
	}
}