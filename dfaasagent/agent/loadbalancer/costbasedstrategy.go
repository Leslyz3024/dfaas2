// SPDX-License-Identifier: AGPL-3.0-or-later
// Copyright 2026 The DFaaS Authors. All rights reserved.
// This file is licensed under the AGPL v3.0 or later license. See LICENSE and
// AUTHORS file for more information.

package loadbalancer

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/unimib-datAI/dfaas/dfaasagent/agent/communication"
	"github.com/unimib-datAI/dfaas/dfaasagent/agent/faas"
	"github.com/unimib-datAI/dfaas/dfaasagent/agent/hacfgupd"
	"github.com/unimib-datAI/dfaas/dfaasagent/agent/infogath/promq"
	"github.com/unimib-datAI/dfaas/dfaasagent/agent/logging"
)

// CostBasedStrategy implements a cost-aware routing load balancing strategy
// It distributes requests between the local node and its neighbours based on
// local response times and remote costs
type CostBasedStrategy struct {
	hacfgupdater   *hacfgupd.Updater
	faas           faas.Provider
	promq          *promq.Client
	lastLocalCosts map[string]float64 //Stores the last local costs for each function
	remoteCosts    map[string]map[string]float64
	remoteCostsMu  sync.RWMutex
}

// RunStrategy handles the periodic execution of the recalculation function
func (strategy *CostBasedStrategy) RunStrategy() error {
	logger := logging.Logger()
	logger.Infof("Starting CostBased strategy")

	ticker := time.NewTicker(_config.RecalcPeriod)
	defer ticker.Stop()

	for range ticker.C {
		start := time.Now().UTC()

		weights, err := strategy.calculateWeights()
		if err != nil {
			return fmt.Errorf("calculating new weights: %w", err)
		}

		if weights == nil {
			continue
		}

		if err = strategy.setProxyWeights(weights); err != nil {
			return fmt.Errorf("setting new weights: %w", err)
		}

		duration := time.Since(start)

		logger.Infow("Iteration completed", "duration", duration.String())
	}

	return nil
}

// OnReceived is executed every time a message from a peer is received
// It processes CostBased messages and stores the valid response times
// received from other nodes
func (strategy *CostBasedStrategy) OnReceived(msg *pubsub.Message) error {
	logger := logging.Logger()

	nodeID := msg.GetFrom().String()

	if nodeID == _p2pHost.ID().String() {
		return nil
	}

	var msgForType struct{ MsgType string }

	if err := json.Unmarshal(msg.GetData(), &msgForType); err != nil {
		logger.Warnf("Deserializing PubSub message: %v", err)
		return nil
	}

	if msgForType.MsgType != MsgTypeCostBased {
		return nil
	}

	var objMsg MsgCostBased

	if err := json.Unmarshal(msg.GetData(), &objMsg); err != nil {
		logger.Warnf("Deserializing CostBased message: %v", err)
		return nil
	}

	validCosts := make(map[string]float64)

	for funcName, cost := range objMsg.LocalCosts {
		if cost > 0 && !math.IsNaN(cost) && !math.IsInf(cost, 0) {
			validCosts[funcName] = cost
		}
	}

	strategy.remoteCostsMu.Lock()

	if strategy.remoteCosts == nil {
		strategy.remoteCosts = make(map[string]map[string]float64)
	}

	strategy.remoteCosts[nodeID] = validCosts

	strategy.remoteCostsMu.Unlock()

	logger.Infof("Received local costs from node %s: %v", nodeID, validCosts)

	return nil
}

// calcolaPesi calculates the load-balancing weights of the local node and its neighbours
func calcolaPesi(
	myNodeID string,
	CL float64,
	CR map[string]float64,
) (map[string]uint, error) {

	if CL <= 0 {
		return nil, fmt.Errorf(
			"local cost must be greater than 0, got %f",
			CL,
		)
	}

	costiInversi := make(map[string]float64)

	CIL := 1 / CL

	costiInversi[myNodeID] = CIL

	CITot := CIL

	for nodeID, remoteCost := range CR {

		if remoteCost <= 0 {
			return nil, fmt.Errorf("remote cost for node %s must be greater than 0, got %f", nodeID, remoteCost)
		}

		CIR := 1 / remoteCost

		costiInversi[nodeID] = CIR

		CITot += CIR
	}

	pesi := make(map[string]uint)

	for nodeID, costoInverso := range costiInversi {
		PP := 100 * costoInverso / CITot
		pesi[nodeID] = uint(math.Round(PP))
	}

	return pesi, nil
}

// calculateWeights calculates the load-balancing weights for each deployed
// FaaS function using local response times and remote costs
func (strategy *CostBasedStrategy) calculateWeights() (map[string]map[string]uint, error) {
	logger := logging.Logger()

	myNodeID := _p2pHost.ID().String()

	// weights maps each function name to its load-balancing weights for each
	// node, including the node itself
	weights := make(map[string]map[string]uint)

	var neighbours []string

	for _, p := range _p2pHost.Network().Peers() {
		if p == _p2pHost.ID() {
			continue
		}

		neighbours = append(
			neighbours,
			p.String(),
		)
	}

	//temporarily:
	//require exactly two remote nodes for testing
	if len(neighbours) != 2 {
		logger.Warnf(
			"Waiting for exactly 2 remote nodes, currently found %d",
			len(neighbours),
		)
		return nil, nil
	}

	// get the list of deployed FaaS functions.
	funcs, err := strategy.faas.Names()
	if err != nil {
		return nil, fmt.Errorf("failed to check deployed functions: %w", err)
	}

	if len(funcs) == 0 {
		logger.Error("Strategy requires at least one deployed function, found none")
		return nil, fmt.Errorf("at least one function required, found %d", len(funcs))
	}

	// measure the average round-trip latency towards each neighbour
	latencies := make(map[string]float64)

	for i := 0; i < len(neighbours); i++ {

		nodeID := neighbours[i]

		latencyMs, err := getLatencyMs(nodeID)
		if err != nil {
			logger.Warnf("Failed to measure latency for node %s: %v", nodeID, err)
			continue
		}

		latencies[nodeID] = latencyMs

		logger.Infof("Measured latency for node %s: %.2f ms", nodeID, latencyMs)
	}

	if strategy.lastLocalCosts == nil {
		strategy.lastLocalCosts = make(map[string]float64)
	}

	// get the average local response time for each function
	// over the last 30 seconds
	end := time.Now().UTC()
	start := end.Add(-30 * time.Second)

	localRespTimes, err := strategy.promq.AvgRespTimeLocal(start, end)
	if err != nil {
		logger.Errorf("Getting local response times: %v", err)
		localRespTimes = nil
	}

	logger.Infof("Local response times from Prometheus (ms): %v", localRespTimes)

	for _, funcName := range funcs {

		weights[funcName] = make(map[string]uint)

		CL, CR := getMockCostsForFunction(
			funcName,
			neighbours,
		)

		// calculate remote costs by adding network latency to remote response times
		for nodeID, remoteExecTime := range CR {

			latencyMs, ok := latencies[nodeID]
			if !ok {
				delete(CR, nodeID)
				continue
			}

			CR[nodeID] = latencyMs + remoteExecTime

			logger.Infof("Function %s: remote node %s, latency = %.2f ms, remote execution time (mock) = %.2f ms, CR = %.2f ms", funcName, nodeID, latencyMs, remoteExecTime, CR[nodeID])
		}

		// update the local cost when a valid measurement is available
		// otherwise, keep the last valid value or use the initial mock value
		if value, ok := localRespTimes[funcName]; ok && value > 0 {
			strategy.lastLocalCosts[funcName] = float64(value)
			logger.Infof("Function %s: new local measurement = %.2f ms", funcName, value)
		}

		if lastCost, ok := strategy.lastLocalCosts[funcName]; ok {
			CL = lastCost
			logger.Infof("Function %s: using last valid CL = %.2f ms", funcName, CL)
		} else {
			logger.Infof("Function %s: using initial mock CL = %.2f ms", funcName, CL)
		}

		pesi, err := calcolaPesi(
			myNodeID,
			CL,
			CR,
		)

		if err != nil {
			return nil, fmt.Errorf("calculating weights for function %s: %w", funcName, err)
		}

		for nodeID, peso := range pesi {
			weights[funcName][nodeID] = peso
		}

		logger.Infof("Function %s: local node %s, CL = %.2f, weight = %d", funcName, myNodeID, CL, weights[funcName][myNodeID])

		for nodeID, remoteCost := range CR {

			logger.Infof("Function %s: remote node %s, CR = %.2f, weight = %d", funcName, nodeID, remoteCost, weights[funcName][nodeID])
		}
	}

	// collect and publish valid local response times to other DFaaS nodes
	localCostsToShare := make(map[string]float64)

	for i := 0; i < len(funcs); i++ {
		funcName := funcs[i]

		if cost, ok := strategy.lastLocalCosts[funcName]; ok {
			if cost > 0 && !math.IsNaN(cost) && !math.IsInf(cost, 0) {
				localCostsToShare[funcName] = cost
			}
		}
	}

	msg := MsgCostBased{
		MsgType:    MsgTypeCostBased,
		LocalCosts: localCostsToShare,
	}

	if err := communication.MarshAndPublish(msg); err != nil {
		logger.Warnf("Publishing local costs: %v", err)
	} else {
		logger.Infof("Published local costs: %v", localCostsToShare)
	}

	debugWeightsNMS(weights)

	return weights, nil
}

// getMockCostsForFunction returns predefined local costs and remote response times
func getMockCostsForFunction(funcName string, neighbours []string) (float64, map[string]float64) {
	CR := make(map[string]float64)

	var CL float64

	switch funcName {
	case "figlet":
		CL = 20.0
		for i, nodeID := range neighbours {

			if i == 0 {
				CR[nodeID] = 30.0
			} else {
				CR[nodeID] = 40.0
			}
		}

	case "shasum":
		CL = 35.0
		for i, nodeID := range neighbours {
			if i == 0 {
				CR[nodeID] = 25.0
			} else {
				CR[nodeID] = 50.0
			}
		}

	case "mlimage":
		CL = 120.0
		for i, nodeID := range neighbours {

			if i == 0 {
				CR[nodeID] = 80.0
			} else {
				CR[nodeID] = 150.0
			}
		}

	default:
		CL = 50.0
		for _, nodeID := range neighbours {
			CR[nodeID] = 60.0
		}
	}

	return CL, CR
}

// Update HAProxy configuration with new weights
func (strategy *CostBasedStrategy) setProxyWeights(weights map[string]map[string]uint) error {
	funcs, err := strategy.faas.WithTimeout()
	if err != nil {
		return fmt.Errorf("get function metadata: %w", err)
	}

	for _, timeout := range funcs {
		if timeout != nil {
			*timeout += 1000
		}
	}

	var neighbors []string

	neighborsPort := make(map[string]string)
	neighborsHost := make(map[string]string)

	for _, p := range _p2pHost.Network().Peers() {
		host, err := extractSingleIPv4(_p2pHost, p)
		if err != nil {
			return fmt.Errorf("failed to build neighbors information: %w", err)
		}

		peerID := p.String()

		neighbors = append(neighbors, peerID)
		neighborsHost[peerID] = host

		neighborsPort[peerID] = strconv.FormatUint(uint64(_config.HAProxyPort), 10)
	}

	data := struct {
		Now           string
		DFaaSNodeID   string
		Functions     map[string]*uint
		Neighbors     []string
		NeighborsPort map[string]string
		NeighborsHost map[string]string
		Weights       map[string]map[string]uint
		FaaSHost      string
		FaaSPort      uint
	}{
		Now:           time.Now().UTC().Format("2006-01-02 15:04:05 MST"),
		DFaaSNodeID:   _p2pHost.ID().String(),
		Functions:     funcs,
		Neighbors:     neighbors,
		NeighborsHost: neighborsHost,
		NeighborsPort: neighborsPort,
		Weights:       weights,
		FaaSHost:      _config.FaaSHost,
		FaaSPort:      _config.FaaSPort,
	}

	return strategy.hacfgupdater.UpdateHAConfig(data)
}
