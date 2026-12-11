"""Maintain NI TTL outputs' thermal duty cycles between BLACS shots.

Configure THERMAL_CHANNELS for the apparatus before
enabling this plugin in ``[BLACS/plugins]``.
"""

import logging
import time
from collections import defaultdict
from math import ceil, isfinite
from operator import index as integer_index

import labscript_utils.h5_lock  # noqa: F401 - required before importing h5py
import h5py
import labscript_utils.properties as properties

from qtutils import inmain, inmain_decorator
from qtutils.qt import QtCore, QtWidgets

from blacs.plugins import callback
from blacs.tab_base_classes import MODE_MANUAL, PluginTab

from .duty import (
    DutyHistory,
    duty_from_intervals,
    duty_from_trace,
    keep_warm_level,
    keep_warm_transition_delay,
    packed_ttl_levels,
    wait_duty_seconds,
)


# One entry per physical output. Periods are in seconds. Each line learns
# its own duty cycle from shots and shares the queue's idle timeout.
THERMAL_CHANNELS = [
    dict(device='pci_6534_1', line='port1/line0', active_high=True, period_s=10.0),
    dict(device='pci_6534_2', line='port0/line7', active_high=True, period_s=10.0),
]
# Entries can override the defaults below with port_index and clock_times_dataset.
# For unstructured two-dimensional DO tables, use this column instead of the
# numeric suffix of ``portN``. Leave as None for the usual port-number mapping.
THERMAL_DO_PORT_INDEX = None
# Fallback used only for legacy shot files lacking the connection-table ports
# property. Current NI_DAQmx shots derive offsets from that property instead.
NI_LINES_PER_PORT = 8
# Absolute HDF5 path to the timestamps for the NI DO table. Set this if the
# shot format does not use one of the automatic candidate paths below. The
# dataset must contain either one time per DO row or interval boundaries.
THERMAL_CLOCK_TIMES_DATASET = None

# Thermalisation policy.
IDLE_TIMEOUT_S = 30.0
DUTY_HISTORY_SIZE = 100
TIMER_INTERVAL_MS = 200
# Allow the queue manager to start a just-dequeued final shot, or requeue a
# repeat, before treating an empty model as an idle queue.
QUEUE_EMPTY_SETTLE_MS = 100
INTERRUPTION_SETTLE_S = 0.1


logger = logging.getLogger('BLACS.plugin.thermalization')


def _split_ttl_channel(channel):
    """Return the NI port name and line number for ``portN/lineM``."""
    try:
        port, line = channel.split('/line')
        line = int(line)
    except (AttributeError, TypeError, ValueError):
        raise ValueError(
            'TTL line must have the form portN/lineM, got %r' % channel
        )
    if not port or line < 0:
        raise ValueError('invalid NI TTL channel %r' % channel)
    return port, line


def _port_index(port, override):
    if override is not None:
        try:
            index = integer_index(override)
        except TypeError:
            raise ValueError('THERMAL_DO_PORT_INDEX must be an integer or None')
        if index < 0:
            raise ValueError('THERMAL_DO_PORT_INDEX must be non-negative')
        return index
    try:
        if not port.startswith('port'):
            raise ValueError
        return int(port[4:])
    except ValueError:
        raise ValueError(
            'set THERMAL_DO_PORT_INDEX for unstructured port %r' % port
        )


def _ttl_levels(do_table, port, line, packed_bit_index, port_index):
    """Return physical TTL levels from structured or packed NI DO tables."""
    if do_table.dtype.names is not None:
        if port not in do_table.dtype.names:
            raise RuntimeError('DO table has no field %r' % port)
        packed_values = do_table[port][:]
        bit_index = line
    else:
        values = do_table[:]
        if values.ndim == 1:
            packed_values = values
            bit_index = packed_bit_index
        elif values.ndim == 2:
            index = _port_index(port, port_index)
            if not 0 <= index < values.shape[1]:
                raise RuntimeError('DO table has no column for %s' % port)
            packed_values = values[:, index]
            bit_index = line
        else:
            raise RuntimeError('unsupported %d-dimensional DO table' % values.ndim)

    return packed_ttl_levels(packed_values, bit_index)


class ThermalChannel:
    """Configuration, duty history and manual output state for one NI line."""

    def __init__(
        self, device, line, active_high, period_s, port_index=THERMAL_DO_PORT_INDEX,
        clock_times_dataset=THERMAL_CLOCK_TIMES_DATASET,
    ):
        self.device = device
        self.line = line
        self.port, self.bit = _split_ttl_channel(line)
        if not isinstance(active_high, bool):
            raise ValueError('active_high must be True or False')
        self.active_high = active_high
        self.period_s = float(period_s)
        if not isfinite(self.period_s) or self.period_s <= 0:
            raise ValueError(
                'period_s must be finite and positive for %s/%s' % (device, line)
            )
        self.port_index = port_index
        self.clock_times_dataset = clock_times_dataset
        self.history = DutyHistory(DUTY_HISTORY_SIZE)
        self.last_shot_duty = None
        self.output_active = None
        self.error = None
        self.waiting_for_manual = False

    def read_sample(self, h5_file, wait_times, wait_durations):
        values = self._read_ttl_levels(h5_file)
        times = self._read_clock_times(h5_file, len(values))
        active, total, value_times = self._trace_duty(times, values)
        wait_active, wait_total = wait_duty_seconds(
            value_times, values, wait_times, wait_durations, self.active_high
        )
        return active + wait_active, total + wait_total, values[-1] == self.active_high

    def set_error(self, message):
        self.error = message
        self.waiting_for_manual = False
        logger.error('%s/%s: %s', self.device, self.line, message)

    def _read_ttl_levels(self, h5_file):
        """Read the configured physical TTL from an NI digital-output table."""
        port, line = self.port, self.bit
        try:
            do_table = h5_file['devices'][self.device]['DO']
        except KeyError:
            raise RuntimeError(
                'no DO table for %s on %s'
                % (self.line, self.device)
            )

        packed_bit_index = None
        if do_table.dtype.names is None and do_table.ndim == 1:
            packed_bit_index = self._packed_bit_index(h5_file, port, line)
        values = _ttl_levels(do_table, port, line, packed_bit_index, self.port_index)
        if not values:
            raise RuntimeError('DO table for %s is empty' % self.device)
        return values

    def _trace_duty(self, times, values):
        """Return programmed duty seconds and the timestamp for each DO value."""
        if len(times) == len(values):
            active_time, total_time = duty_from_trace(
                times, values, active_high=self.active_high
            )
            value_times = times
        elif len(times) == len(values) + 1:
            active_time, total_time = duty_from_intervals(
                times, values, active_high=self.active_high
            )
            value_times = times[:-1]
        else:
            raise RuntimeError(
                'clock-times dataset has %d samples for %d DO rows'
                % (len(times), len(values))
            )
        return active_time, total_time, value_times

    def _read_clock_times(self, h5_file, do_row_count):
        """Load direct timing data for the NI DO table from the shot file."""
        if self.clock_times_dataset is not None:
            candidate_paths = [self.clock_times_dataset]
        else:
            device_path = 'devices/%s' % self.device
            candidate_paths = [
                device_path + '/TIMES',
                device_path + '/CLOCK_TIMES',
                device_path + '/clock_times',
                device_path + '/times',
            ]

        for path in candidate_paths:
            if path in h5_file:
                times = h5_file[path][:]
                if times.ndim != 1:
                    raise RuntimeError(
                        'clock-times dataset %r must be one-dimensional' % path
                    )
                if len(times) in (do_row_count, do_row_count + 1):
                    return times
                raise RuntimeError(
                    'clock-times dataset %r has %d samples for %d DO rows'
                    % (path, len(times), do_row_count)
                )

        raise RuntimeError(
            'no direct clock-times dataset found; set clock_times_dataset'
        )

    def _packed_bit_index(self, h5_file, port_name, line):
        """Find a packed DO bit offset using NI_DAQmx's stored port layout."""
        try:
            connection_properties = properties.get(
                h5_file, self.device, 'connection_table_properties'
            )
            ports = connection_properties['ports']
        except (KeyError, TypeError, AttributeError):
            # Older NI_DAQmx files packed the usual four byte-wide ports.
            if line >= NI_LINES_PER_PORT:
                raise RuntimeError(
                    'line%d is outside legacy %s layout' % (line, port_name)
                )
            return _port_index(port_name, self.port_index) * NI_LINES_PER_PORT + line

        try:
            port_items = ports.items()
        except AttributeError:
            raise RuntimeError('connection-table ports metadata is malformed')

        offset = 0
        for name, port in port_items:
            try:
                supports_buffered = port['supports_buffered']
                num_lines = integer_index(port['num_lines'])
            except (KeyError, TypeError):
                raise RuntimeError(
                    'connection-table metadata for %s is malformed' % name
                )
            if num_lines < 0:
                raise RuntimeError(
                    'connection-table metadata for %s is malformed' % name
                )
            if not supports_buffered:
                continue
            if name == port_name:
                if not 0 <= line < num_lines:
                    raise RuntimeError('line%d is outside %s' % (line, port_name))
                return offset + line
            offset += num_lines
        raise RuntimeError('%s is not a buffered NI port' % port_name)


class Plugin(object):
    def __init__(self, initial_settings):
        self.menu = None
        self.notifications = {}
        self.BLACS = None
        self.tab = None
        self.timer = None
        self.empty_queue_timer = None
        self.keep_warm_timer = None

        self.channels = [ThermalChannel(**entry) for entry in THERMAL_CHANNELS]
        outputs = {(ch.device, ch.port, ch.bit) for ch in self.channels}
        if not outputs or len(outputs) != len(self.channels):
            raise ValueError('Configure at least one TTL output and list each output once')
        self.state = 'Monitoring'
        self.detail = 'Waiting for the first completed shot'

        self.current_shot = None
        self.pending_shot = None
        self.keep_warm_started = None
        self.routine_paused = False
        # Set from BLACS' queue pause button. The button is also updated by
        # ExperimentQueue.manager_paused, so this covers programmatic pauses.
        self.queue_paused = False
        self.queue_pause_started = None
        self.queue_empty = False
        self.queue_empty_started = None
        self.interruption_reason = None
        self.interruption_ready_at = None

    @property
    def keep_warm_active(self):
        return self.keep_warm_started is not None

    # BLACS plugin boilerplate:
    def get_menu_class(self):
        return None

    def get_notification_classes(self):
        return []

    def get_setting_classes(self):
        return []

    def set_menu_instance(self, menu):
        self.menu = menu

    def set_notification_instances(self, notifications):
        self.notifications = notifications

    def get_save_data(self):
        # Duty history deliberately resets when BLACS restarts.
        return {}

    def get_tab_classes(self):
        return {'Thermalization': ThermalizationTab}

    @inmain_decorator(True)
    def tabs_created(self, tabs_dict):
        self.tab = tabs_dict['Thermalization']
        self.tab.plugin = self
        self.tab.pause_button.toggled.connect(self._routine_pause_toggled)

    def plugin_setup_complete(self, BLACS):
        self.BLACS = BLACS
        if self.tab is None:
            raise RuntimeError('Thermalization status tab was not created')
        try:
            queue_pause_button = BLACS['ui'].queue_pause_button
        except (KeyError, AttributeError):
            logger.warning('Could not find BLACS queue pause button')
        else:
            self.queue_paused = queue_pause_button.isChecked()
            queue_pause_button.toggled.connect(self._queue_pause_toggled)
        BLACS['ui'].queue_abort_button.clicked.connect(self._abort_requested)

        queue_model = BLACS['experiment_queue']._model
        self.queue_empty = queue_model.rowCount() == 0
        queue_model.rowsInserted.connect(self._queue_model_changed)
        queue_model.rowsRemoved.connect(self._queue_model_changed)
        queue_model.modelReset.connect(self._queue_model_changed)

        self.empty_queue_timer = QtCore.QTimer(self.tab._ui)
        self.empty_queue_timer.setSingleShot(True)
        self.empty_queue_timer.setInterval(QUEUE_EMPTY_SETTLE_MS)
        self.empty_queue_timer.timeout.connect(self._queue_empty_settled)

        # Keep-warm edges are scheduled independently of the status timer so
        # their accuracy is not quantised by TIMER_INTERVAL_MS.
        self.keep_warm_timer = QtCore.QTimer(self.tab._ui)
        self.keep_warm_timer.setSingleShot(True)
        self.keep_warm_timer.setTimerType(QtCore.Qt.PreciseTimer)
        self.keep_warm_timer.timeout.connect(self._on_keep_warm_timer)

        self.timer = QtCore.QTimer(self.tab._ui)
        self.timer.setInterval(TIMER_INTERVAL_MS)
        self.timer.setTimerType(QtCore.Qt.PreciseTimer)
        self.timer.timeout.connect(self._on_timer_tick)
        self.timer.start()
        self._refresh_status()

    def get_callbacks(self):
        return {
            'pre_transition_to_buffered': self.pre_transition_to_buffered,
            'science_starting': self.science_starting,
            'science_over': self.science_over,
            'shot_complete': self.shot_complete,
        }

    def _set_status(self, state, detail):
        """Update the status model and its tab together."""
        self.state = state
        self.detail = detail
        self._refresh_status()

    def _clear_interruption(self):
        """Clear the pending-interruption marker and its retry deadline."""
        self.interruption_reason = None
        self.interruption_ready_at = None

    @inmain_decorator(True)
    def _routine_pause_toggled(self, paused):
        """Pause or resume keep-warm switching without changing the TTL."""
        self.routine_paused = bool(paused)
        if self.tab is not None:
            self.tab.set_routine_paused(self.routine_paused)

        if self.routine_paused:
            if self.empty_queue_timer is not None:
                self.empty_queue_timer.stop()
            if self.keep_warm_timer is not None:
                self.keep_warm_timer.stop()
            self._set_status(
                'Paused', 'Keep-warm switching paused; outputs held at current levels'
            )
            return

        self._set_status('Monitoring', 'Thermalization routine resumed')
        now = time.monotonic()
        if self.keep_warm_active:
            self._update_keep_warm_cycle(now)
        elif (
            (self.queue_paused or self.queue_empty)
            and self.current_shot is None
            and self.pending_shot is not None
        ):
            self._begin_keep_warm_after_queue_idle()
        else:
            self._on_timer_tick()

    @callback(priority=-100)
    @inmain_decorator(True)
    def pre_transition_to_buffered(self, h5_filepath):
        """End idle pulsing and prepare the next compiled shot's sample."""
        self._clear_interruption()
        pulsed = {ch for ch in self.channels if ch.output_active is not None}
        self._stop_keep_warm()
        self._finalise_pending_shot(time.monotonic())
        # The actual wait durations are written to HDF5 only while BLACS
        # transitions back to manual, so defer duty accounting to shot_complete.
        self.current_shot = {
            'path': h5_filepath,
            # Keep-warm can disturb the first real shot's effective duty. Its
            # programmed portion and following static interval are both ignored.
            'ignore': pulsed,
        }
        self._set_status('Shot running', 'Prepared duty sample for queued shot')

    @inmain_decorator(True)
    def science_starting(self, h5_filepath):
        if self.current_shot is not None:
            self._set_status(
                'Shot running', 'Thermal outputs are controlled by the buffered shot'
            )

    @inmain_decorator(True)
    def science_over(self, h5_filepath):
        """Mark the beginning of the final static interval for this shot."""
        if self.current_shot is None:
            return
        self.current_shot['static_since'] = time.monotonic()

    @callback(priority=100)
    def shot_complete(self, h5_filepath):
        """Read the completed shot once its wait-monitor data has been saved."""
        shot = self.current_shot
        if shot is None:
            return
        try:
            samples, errors = self._read_shot_duty(h5_filepath)
        except Exception as exc:
            samples = {}
            errors = {ch: str(exc) for ch in self.channels}
        inmain(self._record_completed_shot, shot, samples, errors)

    def _record_completed_shot(self, shot, samples, errors):
        # A queue abort can arrive while the queue thread reads the file.
        if self.current_shot is not shot:
            return
        self.current_shot = None
        for channel in self.channels:
            if channel in errors:
                channel.set_error('Could not read shot duty: %s' % errors[channel])
            else:
                channel.error = None
        if not samples:
            self._set_status('Error', 'Could not read duty for any configured output')
            return
        self.pending_shot = shot
        shot['samples'] = samples
        shot.setdefault('static_since', time.monotonic())
        self._set_status('Monitoring', 'Recorded shot duty including measured waits')

        # A queue pause does not interrupt a currently running shot. Once it
        # has completed and BLACS is back in manual mode, finalise it at the
        # pause boundary and begin pulsing without waiting for the idle timer.
        if self.queue_paused:
            self._begin_keep_warm_after_queue_idle()
        elif self.queue_empty:
            self._schedule_keep_warm_for_empty_queue()

    def _queue_pause_toggled(self, paused):
        """React immediately when BLACS pauses or resumes the queue.

        ``manager_paused`` drives this same button, so the signal covers both
        user clicks and pauses requested by other BLACS code.
        """
        self.queue_paused = bool(paused)
        if not self.queue_paused:
            self.queue_pause_started = None
            if self.keep_warm_active:
                self._set_status(
                    self.state,
                    'Queue resumed; keep-warm continues until the next shot',
                )
            return

        self.queue_pause_started = time.monotonic()
        if self.current_shot is not None:
            if self._has_device_error():
                self._begin_keep_warm_after_interruption('Device error')
                return
            self._set_status(
                'Shot running',
                'Queue paused; keep-warm begins when the current shot completes',
            )
            return
        self._begin_keep_warm_after_queue_idle()

    @inmain_decorator(True)
    def _begin_keep_warm_after_queue_idle(self):
        """Exclude a pause or empty queue from the current sample promptly."""
        if self.routine_paused:
            return
        # A queued pause can arrive while shot-complete is still unwinding.
        # Do not pulse until the active shot has relinquished the buffered DO.
        if self.current_shot is not None or self.keep_warm_active:
            return
        if self.pending_shot is None:
            reason = 'Queue paused' if self.queue_paused else 'Queue empty'
            self._set_status(
                'Monitoring', reason + '; no completed shot is available yet'
            )
            return
        # If a pause or queue-empty event occurs just after science_over but
        # before shot_complete has parsed the measured waits, keep only the
        # preceding static interval. An event during a real shot must not
        # truncate it, hence the lower bound at static_since.
        idle_started = [
            timestamp
            for timestamp in (
                self.queue_pause_started,
                self.queue_empty_started,
            )
            if timestamp is not None
        ]
        sample_end = max(
            self.pending_shot['static_since'],
            min(idle_started) if idle_started else time.monotonic(),
        )
        self._finalise_pending_shot(sample_end)
        self._start_keep_warm(time.monotonic())

    def _queue_model_changed(self, *args):
        """Track whether queued work remains without touching hardware yet."""
        is_empty = self.BLACS['experiment_queue']._model.rowCount() == 0
        if is_empty:
            if not self.queue_empty:
                self.queue_empty_started = time.monotonic()
            self.queue_empty = True
            # The final row is removed before its shot starts. Defer the
            # decision briefly so pre_transition_to_buffered can mark it as
            # active, and so repeat mode can reinsert it.
            if self.pending_shot is not None:
                self._schedule_keep_warm_for_empty_queue()
            return

        self.queue_empty = False
        self.queue_empty_started = None

    @inmain_decorator(True)
    def _schedule_keep_warm_for_empty_queue(self):
        if not self.routine_paused and self.empty_queue_timer is not None:
            self.empty_queue_timer.start()

    def _queue_empty_settled(self):
        if (
            not self.routine_paused
            and self.queue_empty
            and self.current_shot is None
            and self.pending_shot is not None
            and not self.keep_warm_active
        ):
            self._begin_keep_warm_after_queue_idle()

    def _has_device_error(self):
        """Return whether a BLACS device tab reports an active error."""
        try:
            tablist = self.BLACS['experiment_queue'].BLACS.tablist
            return any(
                tab.error_message or tab.state == 'fatal error'
                for tab in tablist.values()
            )
        except (AttributeError, KeyError):
            return False

    def _queue_interruption_reason(self):
        """Interpret terminal QueueManager states that end the current shot."""
        try:
            status = self.BLACS['experiment_queue'].get_status().lower()
        except (AttributeError, KeyError):
            return None
        if 'restarted' in status:
            return 'Device restarted'
        if 'aborted' in status:
            return 'Experiment aborted'
        if 'timed out' in status:
            return 'Experiment timed out'
        if 'error' in status or 'failed' in status:
            return 'Experiment failed'
        return None

    def _abort_requested(self):
        """Mark an abort now; start only if BLACS does not run another shot."""
        self._begin_keep_warm_after_interruption('Experiment aborted')

    def _begin_keep_warm_after_interruption(self, reason):
        """Discard an interrupted shot and await manual control of the NI tab."""
        if (
            self.interruption_reason is not None
            or self.keep_warm_active
        ):
            return

        now = time.monotonic()
        # An interrupted shot has no trustworthy recorded duration, so it
        # must never enter the duty history. A preceding completed shot can
        # still be finalised exactly at the device-error boundary.
        self.current_shot = None
        self._finalise_pending_shot(now)
        self.interruption_reason = reason
        self.interruption_ready_at = now + INTERRUPTION_SETTLE_S
        self._set_status(
            'Error', '%s; waiting for thermal NI manual mode' % reason
        )

    def _try_keep_warm_after_interruption(self, now):
        """Start pulsing only after recovery has returned the target to manual."""
        if self.routine_paused or self.interruption_reason is None:
            return
        if now < self.interruption_ready_at:
            return
        self._clear_interruption()
        self._start_keep_warm(now)

    def _read_shot_duty(self, h5_filepath):
        """Read all lines against the same completed shot and measured waits."""
        samples = {}
        errors = {}
        with h5py.File(h5_filepath, 'r') as h5_file:
            waits = self._read_waits(h5_file)
            for channel in self.channels:
                try:
                    samples[channel] = channel.read_sample(h5_file, *waits)
                except Exception as exc:
                    errors[channel] = str(exc)
        return samples, errors

    @staticmethod
    def _read_waits(h5_file):
        """Return wait-monitor timestamps and their measured durations."""
        if 'data/waits' not in h5_file:
            return [], []
        waits = h5_file['data/waits'][:]
        field_names = waits.dtype.names or ()
        if 'time' not in field_names or 'duration' not in field_names:
            raise RuntimeError('data/waits lacks time or duration fields')
        return waits['time'], waits['duration']

    def _finalise_pending_shot(self, now):
        shot = self.pending_shot
        if shot is None:
            return
        static_duration = max(0.0, now - shot['static_since'])
        self.pending_shot = None
        for channel, (active, total, final_active) in shot['samples'].items():
            if channel in shot['ignore']:
                continue
            if final_active:
                active += static_duration
            try:
                channel.last_shot_duty = channel.history.append_seconds(
                    active, total + static_duration
                )
            except ValueError as exc:
                channel.set_error('Invalid duty sample: %s' % exc)
        self._set_status('Monitoring', 'Finalised completed shot duty')

    def _on_timer_tick(self):
        if self.routine_paused:
            self._set_status(
                'Paused', 'Keep-warm switching paused; outputs held at current levels'
            )
            return

        now = time.monotonic()
        if not self.keep_warm_active:
            reason = self._queue_interruption_reason()
            if reason is None and self._has_device_error():
                reason = 'Device error'
            if reason is not None:
                self._begin_keep_warm_after_interruption(reason)
        if self.interruption_reason is not None:
            self._try_keep_warm_after_interruption(now)
            return

        if not self.keep_warm_active:
            if self.pending_shot is None:
                self._refresh_status()
                return
            idle_elapsed = max(0.0, now - self.pending_shot['static_since'])
            if idle_elapsed < IDLE_TIMEOUT_S:
                self._set_status(
                    'Monitoring',
                    'Keep-warm starts after %.1f s idle'
                    % (IDLE_TIMEOUT_S - idle_elapsed),
                )
                return
            self._finalise_pending_shot(now)
            self._start_keep_warm(now)
            return

        if any(ch.waiting_for_manual for ch in self.channels):
            self._update_keep_warm_cycle(now)
        else:
            self._refresh_status()

    def _on_keep_warm_timer(self):
        """Apply a scheduled TTL edge and arm the next edge."""
        if self.keep_warm_active and not self.routine_paused:
            self._update_keep_warm_cycle(time.monotonic())

    def _update_keep_warm_cycle(self, now):
        """Set the current level and schedule the next drift-free cycle edge."""
        elapsed = now - self.keep_warm_started
        changes = defaultdict(list)
        delays = {}
        for channel in self.channels:
            if channel.error:
                continue
            duty = channel.history.mean
            active = keep_warm_level(duty, elapsed, channel.period_s)
            if active != channel.output_active or channel.waiting_for_manual:
                changes[channel.device].append((channel, active))
            delays[channel] = keep_warm_transition_delay(duty, elapsed, channel.period_s)

        for device, levels in changes.items():
            self._program_levels(device, levels)

        # Subtract time spent writing. If a deadline passed during a write,
        # wake promptly and compute the current phase from the original epoch.
        edges = [
            delay for channel, delay in delays.items()
            if delay is not None and not channel.error and not channel.waiting_for_manual
        ]
        if self.keep_warm_timer is not None:
            if edges:
                remaining = min(edges) - (time.monotonic() - now)
                # QTimer intervals are signed 32-bit milliseconds.
                interval_ms = ceil(1000 * min(remaining, (2**31 - 1) / 1000))
                self.keep_warm_timer.start(max(1, interval_ms))
            else:
                self.keep_warm_timer.stop()
        if all(ch.error for ch in self.channels):
            self._set_status('Error', 'No thermal outputs available')
        else:
            self._set_status('Keep-warm', 'Using the learned duty for each output')

    def _program_levels(self, device, levels):
        """Stage coincident edges in the front panel, then program the NI tab once."""
        staged = []
        try:
            tab = self.BLACS['experiment_queue'].BLACS.tablist[device]
            if tab.mode != MODE_MANUAL:
                for channel, _ in levels:
                    channel.waiting_for_manual = True
                return
            for channel, active in levels:
                try:
                    output = tab.get_channel(channel.line)
                    if output is None:
                        raise RuntimeError('configured TTL channel is unavailable')
                    output.set_value(active == channel.active_high, program=False)
                    staged.append((channel, active))
                except Exception as exc:
                    channel.set_error('Could not stage TTL: %s' % exc)
            if staged:
                tab.program_device()
        except Exception as exc:
            for channel, _ in levels:
                channel.set_error('Could not program NI device: %s' % exc)
            return
        for channel, active in staged:
            channel.output_active = active
            channel.waiting_for_manual = False

    def _start_keep_warm(self, now):
        if self.routine_paused:
            return
        self.keep_warm_started = now
        for channel in self.channels:
            if channel.history.mean is None and not channel.error:
                channel.set_error('No duty-cycle history available')
        self._update_keep_warm_cycle(now)

    def _stop_keep_warm(self):
        self.keep_warm_started = None
        for channel in self.channels:
            channel.output_active = None
            channel.waiting_for_manual = False
        if self.keep_warm_timer is not None:
            self.keep_warm_timer.stop()

    @inmain_decorator(True)
    def _refresh_status(self):
        if self.tab is not None:
            self.tab.update_status(
                self.state, self.detail, self.channels, self.keep_warm_started
            )

    def close(self):
        if self.timer is not None:
            inmain(self.timer.stop)
        if self.empty_queue_timer is not None:
            inmain(self.empty_queue_timer.stop)
        if self.keep_warm_timer is not None:
            inmain(self.keep_warm_timer.stop)


class ThermalizationTab(PluginTab):
    def initialise_GUI(self):
        self.plugin = None
        layout = self.get_tab_layout()
        layout.setContentsMargins(18, 18, 18, 18)
        layout.setSpacing(14)

        header_layout = QtWidgets.QHBoxLayout()
        header_layout.setSpacing(12)
        title_layout = QtWidgets.QVBoxLayout()
        title_layout.setSpacing(2)
        title_label = QtWidgets.QLabel('Thermalization')
        title_label.setStyleSheet('font-size: 20px; font-weight: bold;')
        subtitle_label = QtWidgets.QLabel('NI TTL duty-cycle controller')
        title_layout.addWidget(title_label)
        title_layout.addWidget(subtitle_label)
        header_layout.addLayout(title_layout)
        header_layout.addStretch(1)

        self.state_label = QtWidgets.QLabel('Starting…')
        self.state_label.setAlignment(QtCore.Qt.AlignCenter)
        self.state_label.setMinimumWidth(110)
        header_layout.addWidget(self.state_label)
        layout.addLayout(header_layout)

        self.detail_label = QtWidgets.QLabel('Waiting for status…')
        self.detail_label.setWordWrap(True)
        self.detail_label.setMinimumHeight(34)
        layout.addWidget(self.detail_label)

        self.outputs = QtWidgets.QTreeWidget()
        self.outputs.setRootIsDecorated(False)
        self.outputs.setHeaderLabels([
            'NI device', 'TTL line', 'Period', 'Rolling mean', 'Last shot', 'Samples', 'Status'
        ])
        self.outputs.header().setSectionResizeMode(QtWidgets.QHeaderView.ResizeToContents)
        layout.addWidget(self.outputs, 1)
        self.rows = {}

        self.pause_button = QtWidgets.QPushButton('Pause')
        self.pause_button.setCheckable(True)
        self.pause_button.setMinimumHeight(36)
        self.pause_button.setMinimumWidth(120)
        self.pause_button.setToolTip(
            'Pause keep-warm switching and hold all thermal outputs at their current levels'
        )
        self.pause_button.setIcon(
            self.pause_button.style().standardIcon(QtWidgets.QStyle.SP_MediaPause)
        )

        controls_layout = QtWidgets.QHBoxLayout()
        pause_hint = QtWidgets.QLabel(
            'Pause holds all thermal outputs at their current levels.'
        )
        pause_hint.setWordWrap(True)
        controls_layout.addWidget(pause_hint, 1)
        controls_layout.addWidget(self.pause_button)
        layout.addLayout(controls_layout)

    def set_routine_paused(self, paused):
        self.pause_button.setText('Resume' if paused else 'Pause')
        icon = (
            QtWidgets.QStyle.SP_MediaPlay
            if paused
            else QtWidgets.QStyle.SP_MediaPause
        )
        self.pause_button.setIcon(self.pause_button.style().standardIcon(icon))

    def update_status(self, state, detail, channels, keep_warm_started):
        self.state_label.setText(state)
        status_colour = {
            'Monitoring': '#2563a6',
            'Shot running': '#6d4bb8',
            'Keep-warm': '#258246',
            'Paused': '#a16207',
            'Error': '#b42318',
        }.get(state, '#59636e')
        self.state_label.setStyleSheet(
            'QLabel {'
            ' background-color: %s;'
            ' color: white;'
            ' border-radius: 10px;'
            ' padding: 5px 12px;'
            ' font-weight: bold;'
            '}' % status_colour
        )
        now = time.monotonic()
        for channel in channels:
            if channel not in self.rows:
                self.rows[channel] = QtWidgets.QTreeWidgetItem(self.outputs, [
                    channel.device, channel.line, '%g s' % channel.period_s
                ])
            row = self.rows[channel]
            for column, duty in ((3, channel.history.mean), (4, channel.last_shot_duty)):
                row.setText(column, '—' if duty is None else '%.2f%%' % (100 * duty))
            row.setText(5, '%d / %d' % (channel.history.count, DUTY_HISTORY_SIZE))
            status = state
            if channel.error:
                status = 'Error: ' + channel.error
            elif channel.waiting_for_manual and state != 'Paused':
                status = 'Waiting for manual mode'
            elif state == 'Keep-warm':
                status = 'Active' if channel.output_active else 'Inactive'
                if 0 < channel.history.mean < 1:
                    elapsed = now - keep_warm_started
                    remaining = channel.period_s - elapsed % channel.period_s
                    status += ' · cycle resets in %.1f s' % remaining
            row.setText(6, status)
        self.detail_label.setText(detail)

    def get_save_data(self):
        return {}

    def restore_save_data(self, data):
        return
