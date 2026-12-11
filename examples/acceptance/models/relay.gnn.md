# Beacon optical reader

## GNNSection
ActInfPOMDP

## GNNVersionAndFlags
GNN v1

## ModelName
Beacon optical reader

## ModelAnnotation
The optical reader classifies a quiet or ringing beacon from its indicator lamp. Its reading is conditionally independent of the microphone given the beacon state. Rows are dark and lit readings. Columns are quiet and ringing states.

## StateSpaceBlock
s[2,type=float]      # Belief over the quiet and ringing states
o[2,type=int]        # Categorical observation
A[2,2,type=float]    # Observation given state
B[2,2,1,type=float]  # Stationary state under the single action
C[2,type=float]      # Neutral observation preferences
D[2,type=float]      # Initial prior over states
u[1,type=int]        # Single available action
t[1,type=int]        # Discrete timestep

## Connections
D>s
s-A
A-o
s-B
u>B

## InitialParameterization
A={
  (0.7, 0.4),
  (0.3, 0.6)
}
B={
  ((1.0), (0.0)),
  ((0.0), (1.0))
}
C={(0.0, 0.0)}
D={(0.5, 0.5)}

## Time
Time=t
Dynamic
Discrete
ModelTimeHorizon=3

## ActInfOntologyAnnotation
s=HiddenState
o=Observation
A=LikelihoodMatrix
B=TransitionMatrix
C=LogPreferenceVector
D=PriorOverHiddenStates
u=Action
t=Time

## ModelParameters
num_hidden_states: 2
num_obs: 2
num_actions: 1
num_timesteps: 3
b_tensor_order: next_state_previous_state_action

## Footer
A source model for the routed beacon experiment.

## Signature
Unsigned example.
